from __future__ import annotations

import threading
import time
from copy import deepcopy
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from stabilize import Workflow
from stabilize.events import SqliteEventStore
from stabilize.events.base import EntityType, Event, EventType
from stabilize.events.bus import EventBus, SubscriptionMode
from stabilize.events.replay import EventReplayer
from stabilize.events.snapshots import Snapshot
from stabilize.events.subscriptions import SubscriptionManager
from stabilize.persistence.tenancy import bind_tenant
from stabilize.streaming import WorkflowStream, emit_progress
from tests.flow_engine import stage


@pytest.fixture
def events(tmp_path: Any) -> Any:
    return SqliteEventStore(f"sqlite:///{tmp_path}/e.db", create_tables=True)


def _event(kind: EventType = EventType.CUSTOM, wid: str = "w1", at: datetime | None = None, **data: Any) -> Event:
    entity = EntityType.WORKFLOW
    kw = {"timestamp": at} if at else {}
    return Event(event_type=kind, entity_type=entity, entity_id=wid, workflow_id=wid, data=data, **kw)


def test_a_short_consumer_outage_does_not_disable_a_subscription(events: Any) -> None:
    got: list[int] = []
    begin = time.monotonic()

    def handler(event: Event) -> None:
        if time.monotonic() - begin < 4.0:
            raise ConnectionError("consumer is down")
        got.append(event.sequence)

    manager = SubscriptionManager(events, poll_interval=0.1)
    manager.create_subscription("s", handler, start_from="beginning")
    events.append(_event())
    manager.start()
    try:
        deadline = time.monotonic() + 15
        while not got and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        manager.stop()
    assert got, manager.get_subscription_status("s")


def test_a_backlog_drains_faster_than_one_batch_per_poll(events: Any) -> None:
    got: list[int] = []
    for _ in range(1000):
        events.append(_event())
    manager = SubscriptionManager(events, poll_interval=15.0, batch_size=100)
    manager.create_subscription("s", lambda e: got.append(e.sequence), start_from="beginning")
    manager.start()
    try:
        deadline = time.monotonic() + 10
        while len(got) < 1000 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        manager.stop()
    assert len(got) == 1000, f"{len(got)} of 1000 delivered before the second poll"


def test_a_failing_event_does_not_redeliver_the_events_before_it(events: Any) -> None:
    for i in range(10):
        events.append(_event(i=i))
    got: list[int] = []
    failures: list[int] = []

    def handler(event: Event) -> None:
        if event.data["i"] == 5 and len(failures) < 3:
            failures.append(1)
            raise ConnectionError("down")
        got.append(event.data["i"])

    manager = SubscriptionManager(events, poll_interval=0.05)
    manager.create_subscription("s", handler, start_from="beginning")
    manager.start()
    try:
        deadline = time.monotonic() + 10
        while len(set(got)) < 10 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        manager.stop()
    assert len(failures) == 3
    assert got == list(range(10)), got


def test_replay_from_a_snapshot_keeps_the_times(events: Any) -> None:

    events.append(_event(EventType.WORKFLOW_CREATED, application="a", name="n"))
    events.append(_event(EventType.WORKFLOW_STARTED))
    last = events.append(_event(EventType.WORKFLOW_COMPLETED, status="SUCCEEDED"))
    full = EventReplayer(events).rebuild_workflow_state("w1")

    class Snapshots:
        def get_latest_snapshot(self, *_a: Any) -> Any:
            return Snapshot(EntityType.WORKFLOW, "w1", "w1", 1, getattr(last, "sequence", 3) or 3, dict(full))

    again = EventReplayer(events, Snapshots()).rebuild_workflow_state("w1")
    assert full["start_time"] and again == full, f"{again} != {full}"


def test_time_travel_accepts_any_utc_offset(events: Any) -> None:
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    events.append(_event(EventType.WORKFLOW_CREATED, at=base, application="a", name="n"))
    events.append(_event(EventType.WORKFLOW_STARTED, at=base + timedelta(minutes=1)))
    events.append(_event(EventType.WORKFLOW_COMPLETED, at=base + timedelta(minutes=30), status="SUCCEEDED"))
    at = base + timedelta(minutes=10)
    replayer = EventReplayer(events)
    assert replayer.time_travel_query("w1", at)["status"] == "RUNNING"
    for offset in (-5, 9):
        shifted = at.astimezone(timezone(timedelta(hours=offset)))
        assert replayer.time_travel_query("w1", shifted)["status"] == "RUNNING", offset


def test_progress_reaches_a_tenants_stream(monkeypatch: Any, repository: Any, queue: Any) -> None:
    wf = Workflow.create(application="repro", name="x", stages=[stage("a", "mark")])
    got: list[Any] = []
    with bind_tenant("acme"):
        stream = WorkflowStream(wf.id)
        stream.on_event(got.append)
        emit_progress(wf.stages[0], "half way")
        stream.close()
    assert len(got) == 1


def test_the_queue_of_an_async_subscriber_is_released_once_empty() -> None:
    bus = EventBus()
    got: list[Event] = []
    for i in range(50):
        bus.subscribe(f"s{i}", got.append, mode=SubscriptionMode.ASYNC)
        bus.publish(_event())
        bus.unsubscribe(f"s{i}")
    deadline = time.monotonic() + 5
    while (len(got) < 50 or bus._async_pending) and time.monotonic() < deadline:
        time.sleep(0.02)
    left = len(bus._async_pending)
    bus.shutdown()
    assert len(got) == 50, f"{len(got)} of 50 events published before the unsubscribe arrived"
    assert left == 0, f"{left} queues kept for removed subscribers"


def test_an_event_goes_to_the_subscriber_it_was_published_to() -> None:
    bus = EventBus()
    release = threading.Event()
    first: list[Event] = []
    second: list[Event] = []

    def slow(event: Event) -> None:
        release.wait(5)
        first.append(event)

    bus.subscribe("s", slow, mode=SubscriptionMode.ASYNC)
    bus.publish(_event(n=1))
    bus.subscribe("s", second.append, mode=SubscriptionMode.ASYNC)
    bus.publish(_event(n=2))
    release.set()
    bus.shutdown()
    assert [e.data["n"] for e in first] == [1] and [e.data["n"] for e in second] == [2]


def test_a_subscription_returns_to_its_poll_interval_after_an_outage(events: Any) -> None:
    got: list[float] = []
    failures = [6]

    def handler(event: Event) -> None:
        if failures[0] > 0:
            failures[0] -= 1
            raise ConnectionError("consumer is down")
        got.append(time.monotonic())

    manager = SubscriptionManager(events, poll_interval=0.05)
    manager.create_subscription("s", handler, start_from="beginning")
    events.append(_event())
    manager.start()
    try:
        deadline = time.monotonic() + 20
        while not got and time.monotonic() < deadline:
            time.sleep(0.02)
        assert got, manager.get_subscription_status("s")
        events.append(_event())
        appended = time.monotonic()
        while len(got) < 2 and time.monotonic() < appended + 5:
            time.sleep(0.02)
    finally:
        manager.stop()
    assert len(got) == 2 and got[1] - appended < 2.0, "the delay of the outage stayed after it"


def test_a_subscription_with_an_error_limit_is_disabled_at_it(events: Any) -> None:
    calls: list[int] = []

    def handler(event: Event) -> None:
        calls.append(event.sequence)
        raise ConnectionError("consumer is down")

    manager = SubscriptionManager(events, poll_interval=0.02)
    manager.create_subscription("s", handler, start_from="beginning", max_errors=3)
    events.append(_event())
    manager.start()
    try:
        deadline = time.monotonic() + 10
        while len(calls) < 4 and time.monotonic() < deadline:
            status = manager.get_subscription_status("s")
            if status is not None and not status["enabled"]:
                break
            time.sleep(0.02)
        time.sleep(0.5)
        status = manager.get_subscription_status("s")
    finally:
        manager.stop()
    assert status is not None and not status["enabled"] and len(calls) == 3, f"{len(calls)} calls, {status}"


def test_a_failing_subscription_is_not_called_at_the_poll_rate(events: Any) -> None:
    calls: list[float] = []

    def handler(event: Event) -> None:
        calls.append(time.monotonic())
        raise ConnectionError("consumer is down")

    manager = SubscriptionManager(events, poll_interval=0.02)
    manager.create_subscription("s", handler, start_from="beginning")
    events.append(_event())
    manager.start()
    try:
        time.sleep(3.0)
        status = manager.get_subscription_status("s")
    finally:
        manager.stop()
    assert status is not None and status["enabled"], f"disabled after {len(calls)} calls"
    assert 3 <= len(calls) <= 12, f"{len(calls)} calls in 3 s"


def test_time_travel_reads_every_event(events: Any) -> None:
    middle = [_event() for _ in range(100_000)]
    events.append_batch([_event(EventType.WORKFLOW_CREATED), _event(EventType.WORKFLOW_STARTED), *middle])
    events.append(_event(EventType.WORKFLOW_COMPLETED, status="SUCCEEDED"))
    tomorrow = datetime.now(UTC) + timedelta(days=1)
    assert EventReplayer(events).time_travel_query("w1", tomorrow)["status"] == "SUCCEEDED"


def test_replay_leaves_the_snapshot_as_it_was(events: Any) -> None:
    def of_stage(kind: EventType, **data: Any) -> Event:
        ids = {"entity_id": "s1", "workflow_id": "w1"}
        return Event(event_type=kind, entity_type=EntityType.STAGE, data=data, **ids)

    events.append(_event(EventType.WORKFLOW_CREATED, application="a", name="n"))
    started = events.append(of_stage(EventType.STAGE_STARTED, ref_id="s"))
    stored = EventReplayer(events).rebuild_workflow_state("w1")
    snapshot = Snapshot(EntityType.WORKFLOW, "w1", "w1", 1, started.sequence, stored)
    events.append(of_stage(EventType.STAGE_COMPLETED, status="SUCCEEDED"))
    was = deepcopy(stored)

    class Snapshots:
        def get_latest_snapshot(self, *_a: Any) -> Any:
            return snapshot

    again = EventReplayer(events, Snapshots()).rebuild_workflow_state("w1")
    assert again["stages"]["s1"]["status"] == "SUCCEEDED" != was["stages"]["s1"]["status"]
    assert snapshot.state == was
