"""Stages of one concurrency key hold at most its limit of slots, and every stage that waits runs (#142).

A stage with context _concurrency_key K and _concurrency_limit N holds a slot while it is RUNNING,
PAUSED, SUSPENDED or REDIRECT. Each block runs on SQLite and on PostgreSQL. Slot counts are read
with store.retrieve, and from the times each task was executed.

  A        block: 18 stages of one key, limit 6, two processors of 8 workers on one queue, 3 rounds:
           the highest count holding a slot is <= 6
  B        release: the same 18 all SUCCEEDED, each round in less than the 30 s a waiting stage's
           re-check takes
  CONTROL  18 stages without a key on the same processors: all SUCCEEDED, more than 6 RUNNING together
  F1       a holder that ends FAILED_CONTINUE: the waiting stage runs, the two never together
  F2       a holder canceled by CancelStage: the waiting stage is RUNNING
  F3       a holder that ends TERMINAL: the waiting stages stay NOT_STARTED and are never executed
  G        instances added to a dynamic multi-instance parent with max_concurrency=2: 2 hold a slot
  H        6 fixed instances, max_concurrency=2, join after 3: the join completes with 3 done,
           2 hold a slot at most, and every instance SUCCEEDED

    python audit/evaluations/probe_stage_concurrency.py
"""

from __future__ import annotations

import logging
import os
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
from stabilize.resilience.config import HandlerConfig  # noqa: E402
from stabilize.tasks.interface import RetryableTask, Task  # noqa: E402

KEY = "_concurrency_key"
LIMIT = "_concurrency_limit"
OCCUPYING = {"RUNNING", "PAUSED", "SUSPENDED", "REDIRECT"}
POOL = "pool"
RECHECK_SECONDS = 30.0

SPANS: dict[tuple[str, str], list[float]] = {}
RELEASED: set[tuple[str, str]] = set()
LOCK = threading.Lock()


def _seen(stage: StageExecution) -> tuple[str, str]:
    key = (stage.execution.id, stage.ref_id)
    now = time.monotonic()
    with LOCK:
        span = SPANS.setdefault(key, [now, now])
        span[1] = now
    return key


class Polled(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)


class Hold(Polled):
    def execute(self, stage: StageExecution) -> TaskResult:
        _seen(stage)
        polls = int(stage.context.get("polls", 0)) + 1
        if polls < int(stage.context.get("hold_polls", 4)):
            return TaskResult.running(context={"polls": polls})
        return TaskResult.success()


class Gate(Polled):
    def execute(self, stage: StageExecution) -> TaskResult:
        key = _seen(stage)
        with LOCK:
            released = key in RELEASED
        return TaskResult.success() if released else TaskResult.running()


class Trip(Polled):
    def execute(self, stage: StageExecution) -> TaskResult:
        key = _seen(stage)
        with LOCK:
            released = key in RELEASED
        return TaskResult.terminal("the holder failed") if released else TaskResult.running()


class Stumble(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        _seen(stage)
        return TaskResult.failed_continue("the holder failed and the workflow goes on")


class Done(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


TASKS: dict[str, Any] = {"hold": Hold, "gate": Gate, "trip": Trip, "stumble": Stumble, "done": Done}


def _open(kind: str, url: str, create: bool) -> tuple[Any, Any]:
    if kind == "sqlite":
        from stabilize import SqliteQueue, SqliteWorkflowStore

        store = SqliteWorkflowStore(url, create_tables=create)
        queue = SqliteQueue(url, table_name="queue_messages")
        if create:
            queue._create_table()
        return store, queue
    from stabilize import PostgresQueue, PostgresWorkflowStore

    return PostgresWorkflowStore(url), PostgresQueue(url, table_name="queue_messages")


def _processor(store: Any, queue: Any, workers: int = 8) -> QueueProcessor:
    registry = TaskRegistry()
    for name, impl in TASKS.items():
        registry.register(name, impl)
    config = HandlerConfig(
        task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100, handler_retry_delay_seconds=RECHECK_SECONDS
    )
    processor = QueueProcessor(queue, store=store, task_registry=registry, handler_config=config)
    processor.config.max_workers = workers
    processor.config.poll_frequency_ms = 5
    processor.config.retry_delay = timedelta(milliseconds=50)
    return processor


def _stage(ref: str, impl: str, context: dict[str, Any] | None = None) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context=dict(context or {}),
        tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
    )


def _capped(ref: str, impl: str, limit: int, **context: Any) -> StageExecution:
    return _stage(ref, impl, {KEY: POOL, LIMIT: limit, **context})


def _start(store: Any, queue: Any, stages: list[StageExecution]) -> Workflow:
    workflow = Workflow.create(application="probe", name="slots", stages=stages)
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    return workflow


def _by_ref(store: Any, workflow_id: str) -> dict[str, Any]:
    return {s.ref_id: s for s in store.retrieve(workflow_id).stages}


def _holding(store: Any, workflow_id: str, refs: set[str] | None = None) -> list[str]:
    return sorted(
        ref
        for ref, s in _by_ref(store, workflow_id).items()
        if s.status.name in OCCUPYING and (refs is None or ref in refs)
    )


def _executed(workflow_id: str) -> list[str]:
    with LOCK:
        return sorted(ref for execution_id, ref in SPANS if execution_id == workflow_id)


def _together(workflow_id: str) -> int:
    with LOCK:
        spans = [tuple(span) for (execution_id, _), span in SPANS.items() if execution_id == workflow_id]
    edges = sorted([(first, 1) for first, _ in spans] + [(last, -1) for _, last in spans], key=lambda e: (e[0], -e[1]))
    most = now = 0
    for _, step in edges:
        now += step
        most = max(most, now)
    return most


def _release(workflow_id: str, *refs: str) -> None:
    with LOCK:
        RELEASED.update((workflow_id, ref) for ref in refs)


def _step(processor: QueueProcessor, store: Any, workflow_id: str, seconds: float, idle: float = 0.6) -> None:
    deadline = time.monotonic() + seconds
    last = time.monotonic()
    while time.monotonic() < deadline:
        message = processor.queue.poll_one()
        if message is None:
            if store.retrieve(workflow_id).status.is_complete or time.monotonic() - last > idle:
                return
            time.sleep(0.02)
            continue
        last = time.monotonic()
        try:
            processor._handle_message(message)
            processor.queue.ack(message)
        except Exception:
            processor.queue.reschedule(message, timedelta(milliseconds=50))


def fan_out(kind: str, url: str, keyed: bool) -> dict[str, Any]:
    first = _open(kind, url, create=True)
    second = _open(kind, url, create=False)
    first[1].clear()
    context: dict[str, Any] = {"hold_polls": 4}
    if keyed:
        context.update({KEY: POOL, LIMIT: 6})
    workflow = Workflow.create(
        application="probe", name="fan-out", stages=[_stage(f"s{i}", "hold", context) for i in range(18)]
    )
    first[0].store(workflow)
    processors = [_processor(*first), _processor(*second)]
    peak = 0
    for processor in processors:
        processor.start()
    began = time.monotonic()
    try:
        Orchestrator(first[1], store=first[0]).start(workflow)
        deadline = began + 120
        while time.monotonic() < deadline:
            peak = max(peak, len(_holding(first[0], workflow.id)))
            if first[0].retrieve(workflow.id).status.is_complete:
                break
            time.sleep(0.01)
    finally:
        elapsed = time.monotonic() - began
        for processor in processors:
            processor.stop(wait=True, timeout=10)
    result = first[0].retrieve(workflow.id)
    outcome = {
        "peak": peak,
        "together": _together(workflow.id),
        "succeeded": sum(1 for s in result.stages if s.status.name == "SUCCEEDED"),
        "status": result.status.name,
        "seconds": round(elapsed, 1),
    }
    for store, queue in (first, second):
        queue.close()
        store.close()
    return outcome


def failed_continue(store: Any, queue: Any) -> tuple[bool, str]:
    workflow = _start(store, queue, [_capped("a", "stumble", 1), _capped("b", "hold", 1, hold_polls=2)])
    began = time.monotonic()
    _step(_processor(store, queue), store, workflow.id, 20.0, idle=3.0)
    seconds = time.monotonic() - began
    statuses = {ref: s.status.name for ref, s in _by_ref(store, workflow.id).items()}
    together = _together(workflow.id)
    ok = statuses == {"a": "FAILED_CONTINUE", "b": "SUCCEEDED"} and together == 1 and seconds < RECHECK_SECONDS
    return ok, f"{statuses} in {seconds:.1f} s, {together} executing together (want b SUCCEEDED, 1)"


def canceled_holder(store: Any, queue: Any) -> tuple[bool, str]:
    from stabilize.queue.messages import CancelStage

    workflow = _start(store, queue, [_capped(ref, "gate", 2) for ref in ("a", "b", "c")])
    processor = _processor(store, queue)
    _step(processor, store, workflow.id, 2.0)
    held = _holding(store, workflow.id)
    if len(held) != 2:
        return False, f"{held} hold a slot of limit 2 before the cancel"
    before = _by_ref(store, workflow.id)
    waiter = next(ref for ref in before if ref not in held)
    queue.push(CancelStage(execution_type=workflow.type.value, execution_id=workflow.id, stage_id=before[held[0]].id))
    _step(processor, store, workflow.id, 4.0, idle=1.0)
    after = {ref: s.status.name for ref, s in _by_ref(store, workflow.id).items()}
    ok = after[held[0]] == "CANCELED" and after[waiter] == "RUNNING" and len(_holding(store, workflow.id)) == 2
    _release(workflow.id, "a", "b", "c")
    _step(processor, store, workflow.id, 20.0, idle=2.0)
    return ok, f"after {held[0]} was canceled: {after} (want {waiter} RUNNING)"


def terminal_holder(store: Any, queue: Any) -> tuple[bool, str]:
    workflow = _start(store, queue, [_capped(ref, "trip", 1) for ref in ("a", "b", "c")])
    processor = _processor(store, queue)
    _step(processor, store, workflow.id, 2.0)
    held = _holding(store, workflow.id)
    if len(held) != 1:
        return False, f"{held} hold a slot of limit 1 before the failure"
    _release(workflow.id, held[0])
    _step(processor, store, workflow.id, 10.0, idle=2.0)
    ended = store.retrieve(workflow.id).status.name
    statuses = {ref: s.status.name for ref, s in _by_ref(store, workflow.id).items()}
    waiters = {ref: status for ref, status in statuses.items() if ref != held[0]}
    executed = _executed(workflow.id)
    ok = ended == "TERMINAL" and set(waiters.values()) == {"NOT_STARTED"} and executed == held
    return ok, f"workflow {ended}, stages {statuses}, executed {executed} (want only {held})"


def _gated_builder() -> None:
    from stabilize.stages.builder import StageDefinitionBuilder, register_builder

    class Gated(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "gated"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            return [TaskExecution.create("gate", "gate", stage_start=True, stage_end=True)]

    register_builder(Gated())


def dynamic_adds(store: Any, queue: Any) -> tuple[bool, str]:
    from stabilize.queue.messages import AddMultiInstance
    from stabilize.stages.multi_instance_builder import MultiInstanceBuilder

    _gated_builder()
    parent = _stage("mi", "gate")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="gated", max_concurrency=2)
    workflow = _start(store, queue, [parent, *built])
    processor = _processor(store, queue)
    _step(processor, store, workflow.id, 2.0)
    stored = _by_ref(store, workflow.id)["mi"]
    for _ in range(5):
        queue.push(
            AddMultiInstance(
                execution_type=workflow.type.value, execution_id=workflow.id, stage_id=stored.id, instance_context={}
            )
        )
    _step(processor, store, workflow.id, 4.0)
    instances = {ref for ref in _by_ref(store, workflow.id) if "_instance_" in ref}
    held = _holding(store, workflow.id, instances)
    _release(workflow.id, "mi", *instances)
    _step(processor, store, workflow.id, 30.0, idle=3.0)
    result = store.retrieve(workflow.id)
    statuses = sorted({s.status.name for s in result.stages})
    ok = len(instances) == 5 and len(held) == 2 and statuses == ["SUCCEEDED"] and result.status.name == "SUCCEEDED"
    return ok, f"{len(instances)} added, {len(held)} held a slot (want 2), stages ended {statuses}"


def join_after_three(store: Any, queue: Any) -> tuple[bool, str]:
    from stabilize.stages.multi_instance_builder import MultiInstanceBuilder

    _gated_builder()
    parent = _stage("mi", "done")
    built = MultiInstanceBuilder.create_fixed(
        parent_stage=parent, count=6, instance_type="gated", join_threshold=3, max_concurrency=2
    )
    workflow = _start(store, queue, [parent, *built])
    processor = _processor(store, queue)
    instances = {f"mi_instance_{i}" for i in range(6)}
    peak = done = 0
    join_at = None
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and done < 6:
        _step(processor, store, workflow.id, 2.0, idle=0.4)
        stages = _by_ref(store, workflow.id)
        held = [ref for ref in sorted(instances) if stages[ref].status.name in OCCUPYING]
        peak = max(peak, len(held))
        done = sum(1 for ref in instances if stages[ref].status.name == "SUCCEEDED")
        if join_at is None and stages["mi_mi_join"].status.name == "SUCCEEDED":
            join_at = done
        if not held:
            break
        _release(workflow.id, held[0])
    _step(processor, store, workflow.id, 10.0, idle=2.0)
    result = store.retrieve(workflow.id)
    ended = {s.ref_id: s.status.name for s in result.stages if s.ref_id in instances}
    ok = peak == 2 and join_at == 3 and set(ended.values()) == {"SUCCEEDED"} and result.status.name == "SUCCEEDED"
    return ok, (
        f"at most {peak} held a slot (want 2), the join completed with {join_at} done (want 3), "
        f"instances ended {sorted(set(ended.values()))}, workflow {result.status.name}"
    )


STEPPED = [
    ("F1 a holder that fails and continues frees its slot", failed_continue),
    ("F2 a canceled holder frees its slot", canceled_holder),
    ("F3 a holder that ends TERMINAL starts no waiting stage", terminal_holder),
    ("G instances added to a running parent take slots under its limit", dynamic_adds),
    ("H a join after 3 of 6 capped instances", join_after_three),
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

    def report(ok: bool, label: str, detail: str) -> None:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}: {detail}", flush=True)
        if not ok:
            failures.append(label)

    for kind, url in _backend_urls():
        rounds = [fan_out(kind, url(), keyed=True) for _ in range(3)]
        peaks = [r["peak"] for r in rounds]
        together = [r["together"] for r in rounds]
        report(
            max(peaks) <= 6 and max(together) <= 6,
            f"{kind} A block",
            f"holding a slot per round={peaks}, executing together={together} (want <= 6)",
        )
        report(
            all(r["succeeded"] == 18 and r["status"] == "SUCCEEDED" and r["seconds"] < RECHECK_SECONDS for r in rounds),
            f"{kind} B release",
            f"SUCCEEDED per round={[r['succeeded'] for r in rounds]} in {[r['seconds'] for r in rounds]} s "
            f"(want 18, under {RECHECK_SECONDS:.0f} s)",
        )
        free = fan_out(kind, url(), keyed=False)
        report(
            free["succeeded"] == 18 and free["peak"] > 6,
            f"{kind} CONTROL stages without a key run together",
            f"SUCCEEDED={free['succeeded']} RUNNING together={free['peak']} (want 18, > 6)",
        )
        for label, check in STEPPED:
            store, queue = _open(kind, url(), create=True)
            queue.clear()
            try:
                ok, detail = check(store, queue)
            except Exception as error:
                ok, detail = False, f"{type(error).__name__}: {error}"
            finally:
                queue.clear()
                queue.close()
                store.close()
            report(ok, f"{kind} {label}", detail)
    if failures:
        print(f"VERDICT: FAIL — {', '.join(failures)}")
        return 1
    print("VERDICT: PASS — a concurrency key holds its limit, and every stage that waits for a slot runs")
    return 0


if __name__ == "__main__":
    sys.exit(main())
