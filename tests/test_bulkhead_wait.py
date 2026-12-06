from __future__ import annotations

import threading
import time
from fractions import Fraction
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
from stabilize.resilience.config import BulkheadConfig, HandlerConfig, ResilienceConfig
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


class OutOfRoom(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        import stabilize.errors

        with LOCK:
            RUNS.append((stage.execution.id, stage.ref_id))
        raise stabilize.errors.BulkheadCapacityError("no room downstream", retry_after=0.05)


TASKS: dict[str, Any] = {"slow": Slow, "blocked": Blocked, "quick": Quick, "job": Quick, "out_of_room": OutOfRoom}


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    RUNS.clear()
    RELEASE.clear()
    ENTERED.clear()
    yield
    RELEASE.set()


def _config(name: str, limit: int, queued: int = 10, **settings: Any) -> ResilienceConfig:
    return ResilienceConfig(
        bulkheads=((name, BulkheadConfig(max_concurrent=limit, max_queue_size=queued)),),
        database_url=None,
        **settings,
    )


def _processor(
    repository: WorkflowStore, queue: Queue, rc: ResilienceConfig, **handler_settings: Any
) -> tuple[QueueProcessor, Any]:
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
        handler_config=HandlerConfig(**handler_settings) if handler_settings else None,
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


def _slow_pair(repository: WorkflowStore, queue: Queue, limit: int, aware: bool = True) -> dict[str, str]:
    processor, _ = _processor(repository, queue, _config("slow", limit))
    processor.config.max_workers = 4
    if not aware:
        processor.config.bulkhead_aware_claim = False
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


def test_a_task_that_waited_in_its_worker_for_a_slot_does_not_time_out(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    statuses = _slow_pair(file_repository, file_queue, limit=1, aware=False)
    assert statuses == {"a": "SUCCEEDED", "b": "SUCCEEDED"}, (
        f"a task that waited in its worker for a slot timed out without running past its timeout: {statuses}"
    )


def test_two_tasks_with_a_slot_each_complete(file_repository: WorkflowStore, file_queue: Queue) -> None:
    assert _slow_pair(file_repository, file_queue, limit=2) == {"a": "SUCCEEDED", "b": "SUCCEEDED"}


REFUSALS = 12
QUICK_RETRIES: dict[str, Any] = {"task_backoff_min_delay_ms": 100, "task_backoff_max_delay_ms": 100}


def _run_tasks(message: Any, seen: dict[str, int]) -> bool:
    if get_message_type_name(message) != "RunTask":
        return False
    seen["run_task"] += 1
    return True


def _refused(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch, occupied: bool, **settings: Any
) -> tuple[Workflow, int, int]:
    import stabilize.resilience.executor as executor

    monkeypatch.setattr(executor, "CAPACITY_RETRY_SECONDS", 0.2, raising=False)
    processor, manager = _processor(repository, queue, _config("job", 1, queued=0, **settings), **QUICK_RETRIES)
    gate = threading.Event()
    blocker = manager.get("job").execute(gate.wait, 60) if occupied else None
    wf = start(repository, queue, [stage("s", ["job"])])
    seen = {"run_task": 0}

    def watch(message: Any) -> bool:
        if _run_tasks(message, seen) and seen["run_task"] == REFUSALS + 1 and blocker is not None:
            gate.set()
            blocker.result(10)
            time.sleep(0.3)
        return False

    try:
        result = drive(processor, repository, wf.id, timeout=100.0, idle=8.0, drop=watch)
    finally:
        gate.set()
        manager.shutdown(wait=True, timeout=5)
    return result, len([1 for execution_id, _ in RUNS if execution_id == wf.id]), seen["run_task"]


def test_a_task_refused_for_capacity_keeps_its_attempts_and_runs_when_capacity_returns(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, runs, deliveries = _refused(repository, queue, monkeypatch, occupied=True)
    assert (result.status, runs) == (WorkflowStatus.SUCCEEDED, 1), (
        f"a task refused for capacity ended {result.status.name} after {runs} executions "
        f"and {deliveries} deliveries of its RunTask"
    )
    assert deliveries == REFUSALS + 1, deliveries


NEVER_FULL = Fraction(99, 100)


def test_a_task_refused_for_capacity_behind_a_closed_circuit_keeps_its_attempts(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, runs, deliveries = _refused(
        repository, queue, monkeypatch, occupied=True, circuit_failure_threshold=NEVER_FULL
    )
    assert (result.status, runs) == (WorkflowStatus.SUCCEEDED, 1), (
        f"behind a closed circuit, a task refused for capacity ended {result.status.name} after {runs} executions "
        f"and {deliveries} deliveries of its RunTask"
    )
    assert deliveries == REFUSALS + 1, deliveries


def test_a_task_with_a_free_bulkhead_and_a_closed_circuit_runs_once(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, runs, deliveries = _refused(
        repository, queue, monkeypatch, occupied=False, circuit_failure_threshold=NEVER_FULL
    )
    assert (result.status, runs, deliveries) == (WorkflowStatus.SUCCEEDED, 1, 1)


def test_a_task_with_a_free_bulkhead_runs_once(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, runs, deliveries = _refused(repository, queue, monkeypatch, occupied=False)
    assert (result.status, runs, deliveries) == (WorkflowStatus.SUCCEEDED, 1, 1)


def test_a_task_refused_for_capacity_is_queued_again_five_seconds_later(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor, manager = _processor(repository, queue, _config("job", 1, queued=0), **QUICK_RETRIES)
    gate = threading.Event()
    manager.get("job").execute(gate.wait, 60)
    wf = start(repository, queue, [stage("s", ["job"])])
    seen = {"run_task": 0}
    try:
        drive(processor, repository, wf.id, timeout=3.0, idle=1.0, drop=lambda m: _run_tasks(m, seen) and False)
        due = queue.next_ready_in()
        queued = queue.size()
    finally:
        gate.set()
        manager.shutdown(wait=True, timeout=5)
    assert (seen["run_task"], queued) == (1, 1), f"{seen['run_task']} deliveries, {queued} queued"
    assert due is not None and 3.0 < due <= 5.0, f"the refused RunTask is due in {due} s"


def test_a_capacity_error_raised_by_the_task_itself_spends_its_attempts(
    repository: WorkflowStore, queue: Queue
) -> None:
    import stabilize.errors

    assert hasattr(stabilize.errors, "BulkheadCapacityError"), "stabilize.errors has no BulkheadCapacityError"
    processor, manager = _processor(repository, queue, _config("out_of_room", 1), **QUICK_RETRIES)
    wf = start(repository, queue, [stage("s", ["out_of_room"])])
    try:
        result = drive(processor, repository, wf.id, timeout=30.0, idle=5.0)
    finally:
        manager.shutdown(wait=True, timeout=5)
    runs = len([1 for execution_id, _ in RUNS if execution_id == wf.id])
    assert (result.status, runs) == (WorkflowStatus.TERMINAL, 10), (
        f"a task that raised the capacity error itself ended {result.status.name} after {runs} executions"
    )


def _starved(
    repository: WorkflowStore, queue: Queue, workers: int, aware: bool = True, attempts: list[int] | None = None
) -> tuple[bool, str, str]:
    processor, _ = _processor(repository, queue, _config("blocked", 1))
    processor.config.max_workers = workers
    if not aware:
        processor.config.bulkhead_aware_claim = False
    if attempts is not None:
        _record_run_task_attempts(processor, attempts)
    held = start(repository, queue, [stage(ref, ["blocked"]) for ref in ("a", "b")])
    processor.start()
    try:
        assert ENTERED.wait(20), "no blocked task started"
        time.sleep(0.5)
        other = start(repository, queue, [stage("q", ["quick"])])
        finished = _run_until_complete(processor, repository, [other], 10)
        RELEASE.set()
        _run_until_complete(processor, repository, [held, other], 30)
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


def test_with_bulkhead_aware_claiming_off_a_waiting_task_holds_its_worker(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    finished, other, held = _starved(file_repository, file_queue, workers=2, aware=False)
    assert not finished, "with bulkhead-aware claiming off, the second worker was free while a task waited for a slot"
    assert (other, held) == ("SUCCEEDED", "SUCCEEDED")


def _record_run_task_attempts(processor: QueueProcessor, attempts: list[int]) -> None:
    from stabilize.queue.messages import RunTask

    handler = processor._handlers[RunTask]
    handle = handler.handle

    def recording(message: Any) -> None:
        with LOCK:
            attempts.append(int(message.attempts))
        handle(message)

    handler.handle = recording


def test_a_run_task_handed_back_for_capacity_has_not_spent_an_attempt(
    file_repository: WorkflowStore, file_queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    handed_back: list[str] = []
    release = file_queue.release

    def recording(message: Any) -> bool:
        with LOCK:
            handed_back.append(get_message_type_name(message))
        return release(message)

    monkeypatch.setattr(file_queue, "release", recording)
    attempts: list[int] = []
    finished, other, held = _starved(file_repository, file_queue, workers=2, attempts=attempts)
    assert "RunTask" in handed_back, f"no RunTask was handed back for capacity: {handed_back}"
    assert (finished, other, held) == (True, "SUCCEEDED", "SUCCEEDED")
    assert len(attempts) == 3, attempts
    assert max(attempts) == 1, f"a RunTask handed back for capacity came back with attempts {attempts}"
