from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from stabilize import Workflow
from stabilize.events import SqliteEventStore
from stabilize.events.base import EntityType, Event, EventType
from tests.repro.h import Engine, stage


@pytest.fixture
def events(tmp_path: Any) -> Any:
    return SqliteEventStore(f"sqlite:///{tmp_path}/e.db", create_tables=True)


def _event(kind: EventType = EventType.CUSTOM, wid: str = "w1", at: datetime | None = None, **data: Any) -> Event:
    entity = EntityType.WORKFLOW
    kw = {"timestamp": at} if at else {}
    return Event(event_type=kind, entity_type=entity, entity_id=wid, workflow_id=wid, data=data, **kw)


def test_c48_a_short_consumer_outage_does_not_disable_a_subscription(events: Any) -> None:
    from stabilize.events.subscriptions import SubscriptionManager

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


def test_c50_a_backlog_drains_faster_than_one_batch_per_poll(events: Any) -> None:
    from stabilize.events.subscriptions import SubscriptionManager

    got: list[int] = []
    for _ in range(1000):
        events.append(_event())
    manager = SubscriptionManager(events, poll_interval=1.0, batch_size=100)
    manager.create_subscription("s", lambda e: got.append(e.sequence), start_from="beginning")
    manager.start()
    try:
        time.sleep(3.5)
    finally:
        manager.stop()
    assert len(got) == 1000, f"{len(got)} of 1000 delivered after 3.5 s"


def test_c51_replay_from_a_snapshot_keeps_the_times(events: Any) -> None:
    from stabilize.events.replay import EventReplayer
    from stabilize.events.snapshots import Snapshot

    events.append(_event(EventType.WORKFLOW_CREATED, application="a", name="n"))
    events.append(_event(EventType.WORKFLOW_STARTED))
    last = events.append(_event(EventType.WORKFLOW_COMPLETED, status="SUCCEEDED"))
    full = EventReplayer(events).rebuild_workflow_state("w1")

    class Snapshots:
        def get_latest_snapshot(self, *_a: Any) -> Any:
            return Snapshot(EntityType.WORKFLOW, "w1", "w1", 1, getattr(last, "sequence", 3) or 3, dict(full))

    again = EventReplayer(events, Snapshots()).rebuild_workflow_state("w1")
    assert full["start_time"] and again == full, f"{again} != {full}"


def test_c54_time_travel_accepts_any_utc_offset(events: Any) -> None:
    from stabilize.events.replay import EventReplayer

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


def test_c46_progress_reaches_a_tenants_stream(monkeypatch: Any, repository: Any, queue: Any) -> None:
    from stabilize.persistence.tenancy import bind_tenant
    from stabilize.streaming import WorkflowStream, emit_progress

    wf = Workflow.create(application="repro", name="x", stages=[stage("a", "mark")])
    got: list[Any] = []
    with bind_tenant("acme"):
        stream = WorkflowStream(wf.id)
        stream.on_event(got.append)
        emit_progress(wf.stages[0], "half way")
        stream.close()
    assert len(got) == 1


def test_c47_unsubscribing_drops_what_was_pending() -> None:
    from stabilize.events.bus import EventBus, SubscriptionMode

    bus = EventBus()
    for i in range(50):
        bus.subscribe(f"s{i}", lambda e: None, mode=SubscriptionMode.ASYNC)
        bus.publish(_event())
        time.sleep(0.002)
        bus.unsubscribe(f"s{i}")
    time.sleep(0.3)
    left = len(bus._async_pending)
    bus.shutdown()
    assert left == 0, f"{left} queues kept for removed subscribers"


@pytest.mark.parametrize(
    ("schema", "value", "ok"),
    [
        ({"type": ["string", "null"]}, None, True),
        ({"type": ["string", "null"]}, "x", True),
        ({"type": "string"}, None, False),
        ({"type": "number"}, True, False),
        ({"type": "number"}, 1.5, True),
        ({"type": "string", "pattern": "b+"}, "abbc", True),
        ({"type": "string", "pattern": "^b+$"}, "abbc", False),
    ],
)
def test_c57_schema_rules_follow_json_schema(schema: dict[str, Any], value: Any, ok: bool) -> None:
    from stabilize.validation import SchemaValidator

    assert (SchemaValidator(schema).validate(value) == []) == ok


def test_c59_the_monitor_shows_a_task_error(repository: Any, queue: Any) -> None:
    from stabilize import Task, TaskResult
    from stabilize.monitor.data import MonitorDataFetcher

    class Boom(Task):
        def execute(self, s: Any) -> TaskResult:
            raise ValueError("disk is full")

    eng = Engine(repository, queue, {"boom": Boom()})
    eng.run([stage("a", "boom")])
    data = MonitorDataFetcher(repository, queue).fetch(status_filter="all")
    errors = [t.error for w in data.workflows for s in w.stages for t in s.tasks]
    assert any("disk is full" in str(e) for e in errors), errors


def test_c44_an_orchestration_is_validated_like_a_pipeline() -> None:
    def cyclic() -> list[Any]:
        return [stage("a", "mark", {"b"}), stage("b", "mark", {"a"})]

    with pytest.raises(Exception) as pipeline:
        Workflow.create(application="r", name="x", stages=cyclic())
    with pytest.raises(type(pipeline.value)):
        Workflow.create_orchestration(application="r", name="x", stages=cyclic())


@pytest.mark.parametrize("raw", ["0.5", "0.05"])
def test_c40_a_circuit_does_not_open_without_a_failure(monkeypatch: Any, raw: str) -> None:
    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import ResilienceConfig

    monkeypatch.delenv("MG_DATABASE_URL", raising=False)
    monkeypatch.setenv("STABILIZE_CIRCUIT_FAILURE_THRESHOLD", raw)
    config = ResilienceConfig.from_env()
    circuit = WorkflowCircuitFactory(config).get_circuit("w1", "shell")
    calls: list[int] = []
    for _ in range(12):
        circuit(lambda: calls.append(1))()
    assert len(calls) == 12, f"threshold={config.circuit_failure_threshold!r} calls={len(calls)}"


def test_c64_the_error_handling_settings_take_effect(repository: Any, queue: Any, monkeypatch: Any) -> None:
    import sqlite3

    from stabilize.persistence.transaction import TransactionHelper

    monkeypatch.setenv("STABILIZE_ERROR_MAX_RETRIES", "1")
    calls: list[int] = []

    def locked(*_a: Any, **_k: Any) -> Any:
        calls.append(1)
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(repository, "transaction", locked)
    with pytest.raises(sqlite3.OperationalError):
        TransactionHelper(repository, queue).execute_atomic_critical(handler_name="x")
    assert len(calls) == 2, f"{len(calls)} attempts with STABILIZE_ERROR_MAX_RETRIES=1"
