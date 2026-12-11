from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.pool_options import PoolOptions
from stabilize.queue.messages import SignalStage
from stabilize.tasks.interface import RetryableTask, Task
from tests import borrow_watch
from tests.audit_support import drive, make_processor, stage, start
from tests.mg_support import scratch_database, stabilize

pytest.importorskip("psycopg")

POOL_WAIT = 2.0
RELEASED: set[str] = set()
RUNS: dict[str, int] = {}


class Quick(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success(outputs={stage.ref_id: "ran"})


class Fails(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.terminal("the task failed")


class Twice(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=20)

    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        if RUNS[stage.ref_id] < 3:
            return TaskResult.running()
        return TaskResult.success()


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=20)

    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.ref_id in RELEASED:
            return TaskResult.success()
        return TaskResult.running()


class Gate(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.context.get("_signal_name"):
            return TaskResult.success(outputs={"signal": stage.context["_signal_name"]})
        return TaskResult(status=WorkflowStatus.SUSPENDED)


TASKS = {"quick": Quick, "fails": Fails, "twice": Twice, "hold": Hold, "gate": Gate}


class Engine:
    def __init__(self, url: str) -> None:
        from stabilize.persistence.postgres import PostgresWorkflowStore
        from stabilize.queue.postgres import PostgresQueue

        options = PoolOptions(min_size=1, max_size=1, acquire_timeout=POOL_WAIT)
        self.store = PostgresWorkflowStore(url, options=options)
        self.queue = PostgresQueue(url, options=options)
        self.processor = make_processor(self.store, self.queue, TASKS, handler_retry_delay_seconds=0.1)

    def run(self, stages: list[StageExecution]) -> Any:
        self.workflow = start(self.store, self.queue, stages)
        return self.drive()

    def drive(self, seconds: float = 20.0) -> Any:
        return drive(self.processor, self.store, self.workflow.id, timeout=seconds, idle=1.0)

    def close(self) -> None:
        self.queue.close()
        self.store.close()

    def needed_one_connection(self) -> None:
        waited = list(borrow_watch.STARVED)
        assert not waited, (
            f"{len(waited)} borrow(s) waited {POOL_WAIT} s for a second connection on a pool of one; "
            f"the first was at {waited[0][1]} while the connection was held at {waited[0][0]}"
        )


@pytest.fixture()
def engine(postgres_container: Any, monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    RELEASED.clear()
    RUNS.clear()
    with scratch_database(postgres_container, "pool1e") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        built = Engine(url)
        try:
            yield built
        finally:
            built.close()


def _statuses(workflow: Any) -> dict[str, str]:
    return {found.ref_id: found.status.name for found in workflow.stages}


def test_a_chain_and_a_join_complete_on_one_connection(engine: Engine) -> None:
    done = engine.run(
        [
            stage("a", ["quick"]),
            stage("b", ["quick", "quick"], needs={"a"}),
            stage("c", ["twice"], needs={"a"}),
            stage("d", ["quick"], needs={"b", "c"}),
        ]
    )
    engine.needed_one_connection()
    assert done.status == WorkflowStatus.SUCCEEDED, _statuses(done)
    assert RUNS == {"a": 1, "b": 2, "c": 3, "d": 1}


def test_a_failing_task_ends_the_workflow_on_one_connection(engine: Engine) -> None:
    done = engine.run([stage("a", ["quick"]), stage("b", ["fails"], needs={"a"}), stage("c", ["quick"], needs={"b"})])
    engine.needed_one_connection()
    assert done.status == WorkflowStatus.TERMINAL, _statuses(done)
    assert _statuses(done)["b"] == "TERMINAL"


def test_a_suspended_stage_resumes_on_a_signal_on_one_connection(engine: Engine) -> None:
    waiting = engine.run([stage("gate", ["gate"]), stage("after", ["quick"], needs={"gate"})])
    engine.needed_one_connection()
    assert (waiting.status.name, _statuses(waiting)["gate"]) == ("RUNNING", "SUSPENDED")
    gate = waiting.stage_by_ref_id("gate")
    engine.queue.push(
        SignalStage(
            execution_type=waiting.type.value,
            execution_id=waiting.id,
            stage_id=gate.id,
            signal_name="go",
            signal_data={"by": "reviewer"},
            persistent=True,
        )
    )
    done = engine.drive()
    engine.needed_one_connection()
    assert done.status == WorkflowStatus.SUCCEEDED, _statuses(done)
    assert done.stage_by_ref_id("gate").outputs.get("signal") == "go"


def test_a_running_workflow_is_cancelled_on_one_connection(engine: Engine) -> None:
    engine.workflow = start(engine.store, engine.queue, [stage("a", ["hold"]), stage("b", ["quick"], needs={"a"})])
    held = drive(engine.processor, engine.store, engine.workflow.id, timeout=3.0, idle=0.5)
    assert _statuses(held) == {"a": "RUNNING", "b": "NOT_STARTED"}
    Orchestrator(engine.queue, store=engine.store).cancel(held, user="operator", reason="stop")
    done = engine.drive()
    engine.needed_one_connection()
    assert done.status == WorkflowStatus.CANCELED, _statuses(done)
    assert "b" not in RUNS
