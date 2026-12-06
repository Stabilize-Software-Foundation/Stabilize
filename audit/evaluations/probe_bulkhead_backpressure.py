"""A task that waits for a bulkhead slot loses no timeout, no attempt and holds no worker (#142).

Each task type runs through a bulkhead with a limit of concurrent executions. Each block runs on
SQLite and on PostgreSQL, with the processor threaded for A, C and D and stepped for B.

  A        bulkhead of 1, two tasks of 2 s with a 3 s timeout, 4 workers: both SUCCEEDED
  CONTROL  the same with a bulkhead of 2: both SUCCEEDED
  B        bulkhead of 1 with no queue, held by another call: the RunTask is refused 12 times, the
           bulkhead is freed, the task runs once and the workflow SUCCEEDED
  C        bulkhead of 1, 4 workers, 4 tasks that block: a workflow of another task type completes
           while the first blocked task is still executing; after the release both SUCCEEDED
  D        the same with bulkhead_aware_claim off: the other workflow does not complete in 8 s
           while the blocked tasks hold the 4 workers; after the release both SUCCEEDED
  E        2000 RunTasks of a skipped task type are queued ahead of one StartStage: poll_many
           with that type skipped returns the StartStage alone; the time of that claim and of a
           claim with nothing skipped are printed

    python audit/evaluations/probe_bulkhead_backpressure.py
"""

from __future__ import annotations

import logging
import os
import statistics
import sys
import tempfile
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.queue.messages import get_message_type_name  # noqa: E402
from stabilize.resilience.bulkheads import TaskBulkheadManager  # noqa: E402
from stabilize.resilience.circuits import WorkflowCircuitFactory  # noqa: E402
from stabilize.resilience.config import BulkheadConfig, HandlerConfig, ResilienceConfig  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

REFUSALS = 12
BACKLOG = 2000
RUNS: list[str] = []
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
        RELEASE.wait(120)
        return TaskResult.success()


class Quick(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        with LOCK:
            RUNS.append(stage.execution.id)
        return TaskResult.success()


TASKS: dict[str, Any] = {"slow": Slow, "blocked": Blocked, "quick": Quick, "job": Quick}


def _open(kind: str, url: str) -> tuple[Any, Any]:
    if kind == "sqlite":
        from stabilize import SqliteQueue, SqliteWorkflowStore

        store = SqliteWorkflowStore(url, create_tables=True)
        queue = SqliteQueue(url, table_name="queue_messages")
        queue._create_table()
    else:
        from stabilize import PostgresQueue, PostgresWorkflowStore

        store, queue = PostgresWorkflowStore(url), PostgresQueue(url, table_name="queue_messages")
    queue.clear()
    return store, queue


def _config(name: str, limit: int, queued: int = 10) -> ResilienceConfig:
    return ResilienceConfig(
        bulkheads=((name, BulkheadConfig(max_concurrent=limit, max_queue_size=queued)),), database_url=None
    )


def _processor(
    store: Any, queue: Any, rc: ResilienceConfig, workers: int, aware: bool = True
) -> tuple[QueueProcessor, TaskBulkheadManager]:
    registry = TaskRegistry()
    for name, impl in TASKS.items():
        registry.register(name, impl)
    manager = TaskBulkheadManager(rc)
    processor = QueueProcessor(
        queue,
        store=store,
        task_registry=registry,
        bulkhead_manager=manager,
        circuit_factory=WorkflowCircuitFactory(rc),
        handler_config=HandlerConfig(task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100),
    )
    processor.config.poll_frequency_ms = 5
    processor.config.max_workers = workers
    if not aware:
        processor.config.bulkhead_aware_claim = False
    return processor, manager


def _start(store: Any, queue: Any, stages: list[tuple[str, str, dict[str, Any]]]) -> Workflow:
    workflow = Workflow.create(
        application="probe",
        name="bulkhead",
        stages=[
            StageExecution(
                ref_id=ref,
                type="probe",
                name=ref,
                context=dict(context),
                tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
            )
            for ref, impl, context in stages
        ],
    )
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    return workflow


def _complete(store: Any, workflows: list[Workflow], seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if all(store.retrieve(workflow.id).status.is_complete for workflow in workflows):
            return True
        time.sleep(0.05)
    return False


def slow_pair(store: Any, queue: Any, limit: int) -> tuple[bool, str]:
    processor, manager = _processor(store, queue, _config("slow", limit), 4)
    workflow = _start(store, queue, [(ref, "slow", {"seconds": 2.0, "stageTimeoutMs": 3000}) for ref in ("a", "b")])
    processor.start()
    try:
        _complete(store, [workflow], 40)
    finally:
        processor.stop(wait=True, timeout=10)
        manager.shutdown(wait=False)
    statuses = {s.ref_id: s.status.name for s in store.retrieve(workflow.id).stages}
    return statuses == {"a": "SUCCEEDED", "b": "SUCCEEDED"}, f"{statuses} (want both SUCCEEDED)"


def refused_then_run(store: Any, queue: Any) -> tuple[bool, str]:
    processor, manager = _processor(store, queue, _config("job", 1, queued=0), 1)
    gate = threading.Event()
    blocker = manager.get("job").execute(gate.wait, 150)
    workflow = _start(store, queue, [("s", "job", {})])
    deliveries = 0
    began = time.monotonic()
    freed_after = 0.0
    try:
        while time.monotonic() < began + 130:
            message = queue.poll_one()
            if message is None:
                if store.retrieve(workflow.id).status.is_complete:
                    break
                time.sleep(0.05)
                continue
            if get_message_type_name(message) == "RunTask":
                deliveries += 1
                if deliveries == REFUSALS + 1:
                    freed_after = time.monotonic() - began
                    gate.set()
                    blocker.result(10)
                    time.sleep(0.3)
            try:
                processor._handle_message(message)
                queue.ack(message)
            except Exception:
                queue.reschedule(message, timedelta(milliseconds=50))
    finally:
        gate.set()
        manager.shutdown(wait=True, timeout=5)
    status = store.retrieve(workflow.id).status.name
    with LOCK:
        runs = RUNS.count(workflow.id)
    ok = (status, runs, deliveries) == ("SUCCEEDED", 1, REFUSALS + 1)
    return ok, (
        f"workflow {status} after {runs} execution(s) and {deliveries} deliveries of its RunTask; "
        f"the bulkhead was freed after {freed_after:.0f} s (want SUCCEEDED, 1, {REFUSALS + 1})"
    )


def starved(store: Any, queue: Any, aware: bool) -> tuple[bool, str]:
    ENTERED.clear()
    RELEASE.clear()
    processor, manager = _processor(store, queue, _config("blocked", 1), 4, aware)
    held = _start(store, queue, [(f"h{i}", "blocked", {}) for i in range(4)])
    processor.start()
    try:
        if not ENTERED.wait(30):
            return False, "PROBE INVALID: no blocked task started in 30 s"
        time.sleep(0.5)
        other = _start(store, queue, [("q", "quick", {})])
        finished = _complete(store, [other], 8.0)
        executing = ENTERED.is_set() and not RELEASE.is_set()
        RELEASE.set()
        _complete(store, [held, other], 60)
    finally:
        RELEASE.set()
        processor.stop(wait=True, timeout=10)
        manager.shutdown(wait=False)
    ended = (store.retrieve(other.id).status.name, store.retrieve(held.id).status.name)
    ok = finished == aware and executing and ended == ("SUCCEEDED", "SUCCEEDED")
    return ok, (
        f"the other workflow {'completed' if finished else 'did not complete'} while a blocked task was executing "
        f"(want {'completed' if aware else 'did not complete'}); after the release they ended {ended}"
    )


def claim_cost(store: Any, queue: Any) -> tuple[bool, str]:
    from stabilize.queue.messages import RunTask, StartStage

    for index in range(BACKLOG):
        queue.push(
            RunTask(
                execution_type="PIPELINE",
                execution_id="backlog",
                stage_id=f"s{index}",
                task_id=f"t{index}",
                task_type="heavy",
            )
        )
    queue.push(StartStage(execution_type="PIPELINE", execution_id="backlog", stage_id="other"))

    def timed(**kwargs: Any) -> tuple[list[str], float]:
        times, kinds = [], []
        for _ in range(5):
            began = time.perf_counter()
            claimed = queue.poll_many(8, **kwargs)
            times.append((time.perf_counter() - began) * 1000)
            kinds = sorted(get_message_type_name(message) for message in claimed)
            for message in claimed:
                queue.release(message)
        return kinds, statistics.median(times)

    plain, plain_ms = timed()
    skipping, skip_ms = timed(skip=frozenset({"heavy"}))
    ok = skipping == ["StartStage"] and plain == ["RunTask"] * 8
    return ok, (
        f"behind {BACKLOG} queued RunTasks of the skipped type the claim returned {skipping} in {skip_ms:.1f} ms "
        f"(median of 5); with nothing skipped it returned {len(plain)} RunTasks in {plain_ms:.1f} ms"
    )


BLOCKS: list[tuple[str, Any]] = [
    ("A a task that waited for a bulkhead slot keeps its timeout", lambda store, queue: slow_pair(store, queue, 1)),
    ("CONTROL two tasks with a slot each complete", lambda store, queue: slow_pair(store, queue, 2)),
    ("B a task refused for capacity 12 times runs when the bulkhead is freed", refused_then_run),
    ("C a task waiting for a slot holds no worker", lambda store, queue: starved(store, queue, True)),
    ("D with bulkhead-aware claiming off the waiting tasks hold the workers", lambda s, q: starved(s, q, False)),
    ("E a claim that skips a task type with a backlog", claim_cost),
]


def _backend_urls() -> Any:
    with tempfile.TemporaryDirectory() as directory:
        yield "sqlite", lambda: f"sqlite:///{directory}/probe-{time.time_ns()}.db"
    from _backends import postgres_dsn

    with postgres_dsn() as dsn:
        yield "postgres", lambda: dsn


def main() -> int:
    os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    failures: list[str] = []
    for kind, url in _backend_urls():
        for label, block in BLOCKS:
            store, queue = _open(kind, url())
            try:
                ok, detail = block(store, queue)
            except Exception as error:
                ok, detail = False, f"{type(error).__name__}: {error}"
            finally:
                RELEASE.set()
                queue.clear()
                queue.close()
                store.close()
            print(f"[{'PASS' if ok else 'FAIL'}] {kind} {label}: {detail}", flush=True)
            if not ok:
                failures.append(f"{kind} {label}")
    if failures:
        print(f"VERDICT: FAIL — {', '.join(failures)}")
        return 1
    print("VERDICT: PASS — waiting for a bulkhead slot costs a task no timeout, no attempt and no worker")
    return 0


if __name__ == "__main__":
    sys.exit(main())
