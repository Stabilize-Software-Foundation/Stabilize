from __future__ import annotations

import time
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.tasks.interface import Task
from tests import stage_slots_support as slots
from tests.audit_support import drive, make_processor, stage, start

RAN: list[tuple[str, str]] = []


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RAN.append((stage.execution.id, stage.ref_id))
        return TaskResult.success()


class Boom(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.terminal("the holder failed")


TASKS: dict[str, Any] = {**slots.TASKS, "mark": Mark, "boom": Boom}


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    slots.reset()
    RAN.clear()


def _locked(ref: str, impl: str, **context: Any) -> StageExecution:
    locked = stage(ref, [impl], context)
    locked.mutex_key = "ledger"
    return locked


def _processor(repository: WorkflowStore, queue: Queue, retry_delay: float) -> Any:
    return make_processor(
        repository,
        queue,
        TASKS,
        task_backoff_min_delay_ms=100,
        task_backoff_max_delay_ms=100,
        handler_retry_delay_seconds=retry_delay,
    )


def test_a_stage_blocked_on_a_mutex_starts_when_the_holder_completes(repository: WorkflowStore, queue: Queue) -> None:
    wf = start(repository, queue, [_locked("a", "hold", hold_polls=3), _locked("b", "hold", hold_polls=3)])
    result = drive(_processor(repository, queue, 30.0), repository, wf.id, timeout=20.0, idle=3.0)
    statuses = {s.ref_id: s.status.name for s in result.stages}
    assert slots.overlapping(wf.id, ["a", "b"]) == [], "two stages of one mutex ran together"
    assert statuses == {"a": "SUCCEEDED", "b": "SUCCEEDED"}, (
        f"the stage blocked on the mutex did not start after the holder completed: {statuses}"
    )
    assert result.status == WorkflowStatus.SUCCEEDED


def test_two_stages_of_one_mutex_never_run_together(repository: WorkflowStore, queue: Queue) -> None:
    wf = start(repository, queue, [_locked("a", "hold", hold_polls=3), _locked("b", "hold", hold_polls=3)])
    result = drive(_processor(repository, queue, 0.05), repository, wf.id, timeout=20.0, idle=3.0)
    assert slots.overlapping(wf.id, ["a", "b"]) == [], "two stages of one mutex ran together"
    assert {s.ref_id: s.status.name for s in result.stages} == {"a": "SUCCEEDED", "b": "SUCCEEDED"}
    assert result.status == WorkflowStatus.SUCCEEDED


def test_a_stage_that_was_waiting_is_not_started_after_its_workflow_ended(
    repository: WorkflowStore, queue: Queue
) -> None:
    a = stage("a", ["hold", "boom"], {"hold_polls": 5})
    a.mutex_key = "ledger"
    b = _locked("b", "mark")
    b.requisite_stage_ref_ids = {"first"}
    wf = start(repository, queue, [a, stage("first", ["mark"]), b])
    processor = _processor(repository, queue, 2.0)
    ended = drive(processor, repository, wf.id, timeout=10.0, idle=1.0)
    assert ended.status == WorkflowStatus.TERMINAL, ended.status.name
    assert slots.by_ref(repository, wf.id)["b"].status == WorkflowStatus.NOT_STARTED
    time.sleep(2.5)
    drive(processor, repository, wf.id, timeout=3.0, idle=1.0)
    waited = slots.by_ref(repository, wf.id)["b"]
    assert waited.start_time is None, (
        f"a waiting stage was started after its workflow ended TERMINAL; it is now {waited.status.name}"
    )
    assert waited.status == WorkflowStatus.NOT_STARTED
    assert [ref for execution_id, ref in RAN if execution_id == wf.id] == ["first"]


def test_a_stage_that_waited_runs_while_its_workflow_is_still_running(repository: WorkflowStore, queue: Queue) -> None:
    wf = start(repository, queue, [_locked("a", "mark"), _locked("b", "mark")])
    result = drive(_processor(repository, queue, 0.3), repository, wf.id, timeout=10.0, idle=1.0)
    assert sorted(ref for execution_id, ref in RAN if execution_id == wf.id) == ["a", "b"]
    assert result.status == WorkflowStatus.SUCCEEDED
