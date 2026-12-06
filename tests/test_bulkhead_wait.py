from __future__ import annotations

import threading
import time
from dataclasses import replace
from typing import Any

import pytest
from bulkman.config import ExecutionResult

from stabilize import QueueProcessor, StageExecution, TaskRegistry, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import get_message_type_name
from stabilize.resilience.bulkheads import TaskBulkheadManager
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import BulkheadConfig, ResilienceConfig
from stabilize.tasks.interface import Task
from tests.audit_support import drive, stage, start

RUNS: list[tuple[str, str]] = []
RELEASE = threading.Event()
ENTERED = threading.Event()
LOCK = threading.Lock()


class Slow(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        time.sleep(float(stage.context.get("seconds", 1.0)))
        return TaskResult.success()


class Blocked(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        ENTERED.set()
        RELEASE.wait(60)
        return TaskResult.success()


class Quick(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        with LOCK:
            RUNS.append((stage.execution.id, stage.ref_id))
        return TaskResult.success()


TASKS: dict[str, Any] = {"slow": Slow, "blocked": Blocked, "quick": Quick, "job": Quick}


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    RUNS.clear()
    RELEASE.clear()
    ENTERED.clear()
    yield
    RELEASE.set()


def _config(name: str, limit: int, queued: int = 10) -> ResilienceConfig:
    return ResilienceConfig(
        bulkheads=((name, BulkheadConfig(max_concurrent=limit, max_queue_size=queued)),), database_url=None
    )


def _processor(repository: WorkflowStore, queue: Queue, rc: ResilienceConfig) -> tuple[QueueProcessor, Any]:
    registry = TaskRegistry()
    for name, impl in TASKS.items():
        registry.register(name, impl)
    manager = TaskBulkheadManager(rc)
    processor = QueueProcessor(
        queue,
        store=repository,
        task_registry=registry,
        bulkhead_manager=manager,
        circuit_factory=WorkflowCircuitFactory(rc),
    )
    processor.config.poll_frequency_ms = 5
    return processor, manager


def _two_calls(limit: int, seconds: float, timeout: float) -> dict[str, Any]:
    manager = TaskBulkheadManager(_config("slow", limit))
    outcomes: dict[str, Any] = {}

    def work() -> str:
        time.sleep(seconds)
        return "done"

    def call(name: str) -> None:
        try:
            outcomes[name] = manager.execute_with_timeout("slow", work, timeout=timeout)
        except Exception as error:
            outcomes[name] = error

    first = threading.Thread(target=call, args=("first",))
    second = threading.Thread(target=call, args=("second",))
    first.start()
    time.sleep(0.2)
    second.start()
    first.join(20)
    second.join(20)
    manager.shutdown(wait=True, timeout=5)
    return outcomes


def _succeeded(outcome: Any) -> bool:
    return isinstance(outcome, ExecutionResult) and outcome.success and outcome.result == "done"


def test_a_call_that_waited_for_a_slot_keeps_its_whole_timeout() -> None:
    outcomes = _two_calls(limit=1, seconds=1.0, timeout=1.6)
    assert _succeeded(outcomes["first"]), outcomes["first"]
    assert _succeeded(outcomes["second"]), (
        f"a call that waited for a slot and then ran 1.0 s of its 1.6 s timeout ended {outcomes['second']!r}"
    )


def test_two_calls_that_do_not_wait_both_succeed() -> None:
    outcomes = _two_calls(limit=2, seconds=1.0, timeout=1.6)
    assert _succeeded(outcomes["first"]), outcomes["first"]
    assert _succeeded(outcomes["second"]), outcomes["second"]


def test_a_call_that_runs_past_its_timeout_after_waiting_still_times_out() -> None:
    outcomes = _two_calls(limit=1, seconds=1.0, timeout=0.5)
    assert not _succeeded(outcomes["first"]), outcomes["first"]
    assert not _succeeded(outcomes["second"]), outcomes["second"]


def _run_until_complete(
    processor: QueueProcessor, repository: WorkflowStore, workflows: list[Workflow], seconds: float
) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if all(repository.retrieve(wf.id).status.is_complete for wf in workflows):
            return True
        time.sleep(0.05)
    return False


def _slow_pair(repository: WorkflowStore, queue: Queue, limit: int) -> dict[str, str]:
    processor, _ = _processor(repository, queue, _config("slow", limit))
    processor.config.max_workers = 4
    stages = [stage(ref, ["slow"], {"seconds": 2.0, "stageTimeoutMs": 3000}) for ref in ("a", "b")]
    wf = start(repository, queue, stages)
    processor.start()
    try:
        _run_until_complete(processor, repository, [wf], 30)
    finally:
        processor.stop(wait=True, timeout=10)
    return {s.ref_id: s.status.name for s in repository.retrieve(wf.id).stages}


def test_a_task_that_waited_for_a_bulkhead_slot_does_not_time_out(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    statuses = _slow_pair(file_repository, file_queue, limit=1)
    assert statuses == {"a": "SUCCEEDED", "b": "SUCCEEDED"}, (
        f"a task that waited for a bulkhead slot timed out without running past its timeout: {statuses}"
    )


def test_two_tasks_with_a_slot_each_complete(file_repository: WorkflowStore, file_queue: Queue) -> None:
    assert _slow_pair(file_repository, file_queue, limit=2) == {"a": "SUCCEEDED", "b": "SUCCEEDED"}


def _refused(repository: WorkflowStore, queue: Queue, occupied: bool) -> tuple[Workflow, int]:
    processor, manager = _processor(repository, queue, _config("job", 1, queued=0))
    gate = threading.Event()
    blocker = manager.get("job").execute(gate.wait, 60) if occupied else None
    wf = start(repository, queue, [stage("s", ["job"])])
    seen = {"run_task": 0}

    def watch(message: Any) -> bool:
        if get_message_type_name(message) != "RunTask":
            return False
        seen["run_task"] += 1
        if seen["run_task"] == 1:
            queue.push(replace(message, message_id=None, max_attempts=2))
            return True
        if seen["run_task"] == 4 and blocker is not None:
            gate.set()
            blocker.result(10)
            time.sleep(0.3)
        return False

    try:
        result = drive(processor, repository, wf.id, timeout=40.0, idle=8.0, drop=watch)
    finally:
        gate.set()
        manager.shutdown(wait=True, timeout=5)
    return result, len([1 for execution_id, _ in RUNS if execution_id == wf.id])


def test_a_task_refused_for_capacity_keeps_its_attempts_and_runs_when_capacity_returns(
    repository: WorkflowStore, queue: Queue
) -> None:
    result, runs = _refused(repository, queue, occupied=True)
    assert (result.status, runs) == (WorkflowStatus.SUCCEEDED, 1), (
        f"a task refused for capacity ended {result.status.name} after {runs} executions"
    )


def test_a_task_with_a_free_bulkhead_runs_once(repository: WorkflowStore, queue: Queue) -> None:
    result, runs = _refused(repository, queue, occupied=False)
    assert (result.status, runs) == (WorkflowStatus.SUCCEEDED, 1)


def _starved(repository: WorkflowStore, queue: Queue, workers: int) -> tuple[bool, str, str]:
    processor, _ = _processor(repository, queue, _config("blocked", 1))
    processor.config.max_workers = workers
    held = start(repository, queue, [stage(ref, ["blocked"]) for ref in ("a", "b")])
    processor.start()
    try:
        assert ENTERED.wait(20), "no blocked task started"
        time.sleep(0.5)
        other = start(repository, queue, [stage("q", ["quick"])])
        finished = _run_until_complete(processor, repository, [other], 10)
        RELEASE.set()
        _run_until_complete(processor, repository, [held], 30)
    finally:
        RELEASE.set()
        processor.stop(wait=True, timeout=10)
    return finished, repository.retrieve(other.id).status.name, repository.retrieve(held.id).status.name


def test_a_task_waiting_for_a_bulkhead_slot_does_not_hold_a_worker_from_other_work(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    finished, other, held = _starved(file_repository, file_queue, workers=2)
    assert finished, f"another workflow did not complete while a task waited for a bulkhead slot: it is {other}"
    assert (other, held) == ("SUCCEEDED", "SUCCEEDED")


def test_another_workflow_completes_when_a_worker_is_free(file_repository: WorkflowStore, file_queue: Queue) -> None:
    finished, other, held = _starved(file_repository, file_queue, workers=3)
    assert finished, other
    assert (other, held) == ("SUCCEEDED", "SUCCEEDED")
