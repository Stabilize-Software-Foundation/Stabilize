from __future__ import annotations

import time
from typing import Any

import pytest

from stabilize import Orchestrator
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import CancelStage, StartStage
from stabilize.resilience.config import HandlerConfig
from tests import stage_slots_support as slots
from tests.audit_support import drive, drive_until, make_processor, stage, start

POOL = "pool"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    slots.reset()


def _processor(repository: WorkflowStore, queue: Queue, retry_delay: float = 30.0, recheck: float | None = None) -> Any:
    settings: dict[str, Any] = {
        "task_backoff_min_delay_ms": 100,
        "task_backoff_max_delay_ms": 100,
        "handler_retry_delay_seconds": retry_delay,
    }
    if recheck is not None:
        assert hasattr(HandlerConfig, "stage_slot_recheck_max_seconds"), (
            "HandlerConfig has no stage_slot_recheck_max_seconds"
        )
        settings["stage_slot_recheck_max_seconds"] = recheck
    return make_processor(repository, queue, slots.TASKS, **settings)


def _one_holder(repository: WorkflowStore, workflow_id: str, limit: int = 1) -> str:
    began = slots.started(repository, workflow_id)
    assert len(began) == limit, f"stages beyond the limit started: {began} of limit {limit}"
    return began[0]


def test_stages_waiting_for_a_slot_are_not_started_after_the_holder_ends_the_workflow_terminal(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "trip", POOL, 1) for ref in ("a", "b", "c")])
    processor = _processor(repository, queue, retry_delay=3.0, recheck=3.0)
    drive(processor, repository, wf.id, timeout=1.0, idle=0.5)
    holder = _one_holder(repository, wf.id)
    slots.release(wf.id, holder)
    ended = drive(processor, repository, wf.id, timeout=10.0, idle=1.0)
    assert ended.status == WorkflowStatus.TERMINAL, ended.status.name
    assert queue.size() == 2, f"{queue.size()} queued messages for two stages that wait"
    time.sleep(2.5)
    drive(processor, repository, wf.id, timeout=2.0, idle=1.0)
    stages = slots.by_ref(repository, wf.id)
    left = {ref: (s.status.name, s.start_time) for ref, s in stages.items() if ref != holder}
    assert stages[holder].status == WorkflowStatus.TERMINAL
    assert set(left.values()) == {("NOT_STARTED", None)}, f"stages that waited for the failed holder: {left}"
    assert slots.executed(wf.id) == [holder]
    assert queue.size() == 0, f"{queue.size()} message(s) left in the queue of an ended workflow"


def test_stages_waiting_for_a_slot_are_canceled_without_starting_when_the_workflow_is_canceled(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "gate", POOL, 1) for ref in ("a", "b", "c")])
    processor = _processor(repository, queue)
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    holder = _one_holder(repository, wf.id)
    Orchestrator(queue, store=repository).cancel(repository.retrieve(wf.id), "tester", "stop")
    ended = drive(processor, repository, wf.id, timeout=10.0, idle=1.0)
    assert ended.status == WorkflowStatus.CANCELED, ended.status.name
    stages = slots.by_ref(repository, wf.id)
    assert {ref: s.status.name for ref, s in stages.items()} == {"a": "CANCELED", "b": "CANCELED", "c": "CANCELED"}
    assert slots.started(repository, wf.id) == [holder]
    assert slots.executed(wf.id) == [holder]


def test_the_stages_that_wait_all_run_after_the_only_holder_is_canceled(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "gate", POOL, 1) for ref in ("a", "b", "c")])
    processor = _processor(repository, queue)
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    holder = _one_holder(repository, wf.id)
    before = slots.by_ref(repository, wf.id)
    queue.push(CancelStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=before[holder].id))
    running = drive(processor, repository, wf.id, timeout=2.0, idle=1.0)
    assert running.status == WorkflowStatus.RUNNING, (
        f"the workflow is {running.status.name} while stages still wait for the slot the canceled holder left"
    )
    assert len(slots.occupying(repository, wf.id, POOL)) == 1
    for ref in ("a", "b", "c"):
        slots.release(wf.id, ref)
    ended = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    expected = {ref: "SUCCEEDED" for ref in ("a", "b", "c")}
    expected[holder] = "CANCELED"
    assert {s.ref_id: s.status.name for s in ended.stages} == expected
    assert ended.status == WorkflowStatus.CANCELED
    assert slots.overlapping(wf.id, ["a", "b", "c"]) == []


def test_a_waiting_stage_that_is_blocked_on_a_mutex_lets_the_next_one_take_the_slot(
    repository: WorkflowStore, queue: Queue
) -> None:
    first = slots.capped("first", "gate", POOL, 1, needs={"pre"})
    first.mutex_key = "ledger"
    locker = stage("locker", ["gate"], needs={"opener"})
    locker.mutex_key = "ledger"
    stages = [
        slots.capped("holder", "gate", POOL, 1),
        stage("pre", ["hold"], {"hold_polls": 1}),
        first,
        stage("delay", ["hold"], {"hold_polls": 3}),
        slots.capped("second", "gate", POOL, 1, needs={"delay"}),
        stage("opener", ["gate"]),
        locker,
    ]
    wf = start(repository, queue, stages)
    processor = _processor(repository, queue)

    def marks() -> dict[str, Any]:
        return {ref: s.context.get(slots.WAITING) for ref, s in slots.by_ref(repository, wf.id).items()}

    def status_of(ref: str) -> WorkflowStatus:
        return slots.by_ref(repository, wf.id)[ref].status

    drive_until(processor, repository, wf.id, lambda: None not in (marks()["first"], marks()["second"]))
    drive(processor, repository, wf.id, timeout=2.0, idle=0.5)
    began = slots.started(repository, wf.id)
    assert began == ["delay", "holder", "opener", "pre"], f"stages beyond the limit started: {began} of limit 1"
    waiting = marks()
    assert None not in (waiting["first"], waiting["second"]), f"a stage beyond the limit did not wait: {waiting}"
    assert waiting["first"] < waiting["second"], waiting
    slots.release(wf.id, "opener")
    drive_until(processor, repository, wf.id, lambda: status_of("locker") == WorkflowStatus.RUNNING)
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    assert status_of("locker") == WorkflowStatus.RUNNING
    slots.release(wf.id, "holder")
    drive_until(processor, repository, wf.id, lambda: status_of("second") == WorkflowStatus.RUNNING)
    drive(processor, repository, wf.id, timeout=2.0, idle=0.5)
    now = {ref: s.status.name for ref, s in slots.by_ref(repository, wf.id).items()}
    assert (now["first"], now["second"]) == ("NOT_STARTED", "RUNNING"), (
        f"the slot stayed empty behind a stage blocked on a mutex: {now}"
    )
    for ref in ("locker", "second", "first"):
        slots.release(wf.id, ref)
    ended = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    assert {s.status.name for s in ended.stages} == {"SUCCEEDED"}, {s.ref_id: s.status.name for s in ended.stages}
    assert slots.overlapping(wf.id, ["holder", "first", "second"]) == []
    assert slots.overlapping(wf.id, ["locker", "first"]) == []


def test_a_waiting_stage_starts_at_its_recheck_when_no_wake_reaches_it(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        from stabilize.persistence.store import slot_wake
    except ImportError:
        pytest.fail("stabilize.persistence.store has no slot_wake")
    monkeypatch.setattr(slot_wake, "wake_freed", lambda store, queue, freed: None)
    wf = start(repository, queue, [slots.capped(ref, "hold", POOL, 1, hold_polls=2) for ref in ("a", "b", "c")])
    result = drive(_processor(repository, queue, retry_delay=0.3, recheck=0.3), repository, wf.id, 20.0, 3.0)
    statuses = {s.ref_id: s.status.name for s in result.stages}
    assert statuses == {"a": "SUCCEEDED", "b": "SUCCEEDED", "c": "SUCCEEDED"}, (
        f"stages that no wake reached did not start at their re-check: {statuses}"
    )
    assert slots.overlapping(wf.id, ["a", "b", "c"]) == []


def test_a_waiting_stage_keeps_one_queued_start_however_many_are_delivered(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "gate", POOL, 1) for ref in ("a", "b", "c", "d")])
    processor = _processor(repository, queue)
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    holder = _one_holder(repository, wf.id)
    stages = slots.by_ref(repository, wf.id)
    waiters = [s for ref, s in stages.items() if ref != holder]
    assert queue.size() == 4, f"{queue.size()} queued messages for one running task and three waiting stages"
    for _ in range(2):
        for waiter in waiters:
            queue.push(StartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=waiter.id))
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    assert queue.size() == 4, f"{queue.size()} queued messages after six more starts were delivered to the waiters"
    assert all(queue.has_pending_message_for_stage(waiter.id) for waiter in waiters)
    assert slots.started(repository, wf.id) == [holder]
    for ref in stages:
        slots.release(wf.id, ref)
    ended = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    assert {s.status.name for s in ended.stages} == {"SUCCEEDED"}
    assert slots.overlapping(wf.id, ["a", "b", "c", "d"]) == []
    assert queue.size() == 0
