from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, TaskExecution, TaskResult
from stabilize.models.stage import JoinType
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import get_message_type_name
from stabilize.tasks.interface import RetryableTask, Task
from tests.audit_support import drive, drive_until, make_processor, stage, start

RELEASED: set[str] = set()
RUNS: dict[str, int] = {}
SETTINGS: dict[str, Any] = {
    "task_backoff_min_delay_ms": 50,
    "task_backoff_max_delay_ms": 50,
    "handler_retry_delay_seconds": 0.2,
    "max_stage_wait_retries": 3,
}
FIRED = [JoinType.N_OF_M, JoinType.DISCRIMINATOR]


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=50)

    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.ref_id not in RELEASED:
            return TaskResult.running()
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success()


class Quick(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success()


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    RELEASED.clear()
    RUNS.clear()


class Joined:
    def __init__(self, repository: WorkflowStore, queue: Queue, join_type: JoinType, impl: str) -> None:
        self.repository = repository
        self.engine = make_processor(repository, queue, {"hold": Hold, "quick": Quick}, **SETTINGS)
        self.join = StageExecution(
            ref_id="join",
            type="test",
            name="join",
            requisite_stage_ref_ids={"fast", "slow"},
            join_type=join_type,
            join_threshold=1 if join_type == JoinType.N_OF_M else 0,
            tasks=[TaskExecution.create("join", impl, stage_start=True, stage_end=True)],
        )
        self.workflow = start(repository, queue, [stage("fast", ["quick"]), stage("slow", ["hold"]), self.join])
        self.starts = 0

    def watch(self, message: Any) -> bool:
        if get_message_type_name(message) == "StartStage" and message.stage_id == self.join.id:
            self.starts += 1
        return False

    def run(self, seconds: float) -> tuple[str, str]:
        result = drive(self.engine, self.repository, self.workflow.id, timeout=seconds, idle=1.0, drop=self.watch)
        return result.status.name, result.stage_by_ref_id("join").status.name

    def state(self) -> tuple[str, str]:
        workflow = self.repository.retrieve(self.workflow.id)
        return workflow.status.name, workflow.stage_by_ref_id("join").status.name

    def wait(self, reached: Any) -> None:
        drive_until(self.engine, self.repository, self.workflow.id, reached, drop=self.watch)

    def reach(self, expected: tuple[str, str], seconds: float) -> tuple[str, str]:
        self.wait(lambda: self.state() == expected)
        return self.run(seconds)


@pytest.mark.parametrize("join_type", FIRED, ids=lambda kind: kind.name)
def test_a_workflow_completes_when_the_last_upstream_of_a_fired_join_completes(
    repository: WorkflowStore, queue: Queue, join_type: JoinType
) -> None:
    joined = Joined(repository, queue, join_type, "quick")
    assert joined.reach(("RUNNING", "SUCCEEDED"), 1.5) == ("RUNNING", "SUCCEEDED")
    joined.starts = 0
    RELEASED.add("slow")
    workflow, join = joined.reach(("SUCCEEDED", "SUCCEEDED"), 4.0)
    assert (workflow, join) == ("SUCCEEDED", "SUCCEEDED"), (
        f"after the last upstream of a fired {join_type.name} join completed, "
        f"the workflow was {workflow} and the join {join}"
    )
    assert joined.starts == 1, f"{joined.starts} StartStage messages reached the fired join"
    assert RUNS == {"fast": 1, "slow": 1, "join": 1}


@pytest.mark.parametrize("join_type", FIRED, ids=lambda kind: kind.name)
def test_a_fired_join_keeps_running_when_its_last_upstream_completes(
    repository: WorkflowStore, queue: Queue, join_type: JoinType
) -> None:
    joined = Joined(repository, queue, join_type, "hold")
    assert joined.reach(("RUNNING", "RUNNING"), 1.5) == ("RUNNING", "RUNNING")
    joined.starts = 0
    RELEASED.add("slow")
    joined.wait(lambda: joined.starts >= 1)
    workflow, join = joined.run(2.5)
    assert (workflow, join) == ("RUNNING", "RUNNING"), (
        f"a fired {join_type.name} join that was running when its last upstream completed "
        f"became {join}, and the workflow {workflow}"
    )
    assert joined.starts == 1, f"{joined.starts} StartStage messages reached the running join"
    RELEASED.add("join")
    assert joined.reach(("SUCCEEDED", "SUCCEEDED"), 4.0) == ("SUCCEEDED", "SUCCEEDED")
    assert RUNS == {"fast": 1, "slow": 1, "join": 1}


def test_an_and_join_starts_when_its_last_upstream_completes(repository: WorkflowStore, queue: Queue) -> None:
    joined = Joined(repository, queue, JoinType.AND, "quick")
    assert joined.run(1.5) == ("RUNNING", "NOT_STARTED")
    RELEASED.add("slow")
    assert joined.reach(("SUCCEEDED", "SUCCEEDED"), 4.0) == ("SUCCEEDED", "SUCCEEDED")
    assert RUNS == {"fast": 1, "slow": 1, "join": 1}
