"""An instance added at run time while its parent waits for it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import SignalStage
from stabilize.stages.builder import register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.tasks.interface import RetryableTask
from tests.dynamic_instance_support import WorkStageBuilder
from tests.flow_engine import Engine, by_ref, show, stage


class Waits(RetryableTask):
    """Suspends until a signal arrives, or polls until the added instance has completed."""

    def __init__(self, store: Any, suspends: bool) -> None:
        self.store, self.suspends = store, suspends

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        if self.suspends:
            return TaskResult.success() if s.context.get("_signal_name") else TaskResult.suspend()
        stages = self.store.retrieve(s.execution.id).stages
        done = any(one.ref_id == "plan_instance_1" and one.status.is_complete for one in stages)
        return TaskResult.success() if done else TaskResult.running()


def _until(engine: Engine, wid: str, status: S) -> None:
    for _ in range(400):
        if by_ref(engine.store.retrieve(wid), "plan").status == status:
            return
        engine.processor.process_one()
    raise AssertionError(show(engine.store.retrieve(wid), engine))


@pytest.mark.parametrize("parent", ["RUNNING", "SUSPENDED", "PAUSED"])
def test_an_added_instance_runs_while_its_parent_waits_for_it(
    file_repository: Any, file_queue: Any, parent: str
) -> None:
    register_builder(WorkStageBuilder())
    engine = Engine(file_repository, file_queue, {"waits": Waits(file_repository, parent == "SUSPENDED")})
    plan = stage("plan", "waits")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=plan, instance_type="work", initial_count=0)
    wid = engine.start([plan, *built, stage("after", "mark", {"plan_mi_join"})])
    orchestrator = Orchestrator(file_queue, store=file_repository)
    if parent == "PAUSED":
        _until(engine, wid, S.RUNNING)
        file_repository.pause(wid, "tester")
    _until(engine, wid, S[parent])
    orchestrator.add_multi_instance(wid, plan.id, {})
    engine.drive(wid, timeout=2, idle=0.5)
    if parent == "PAUSED":
        orchestrator.unpause(file_repository.retrieve(wid))
    wf = engine.drive(wid, timeout=6, idle=1.0)
    assert by_ref(wf, "plan_instance_1").status == S.SUCCEEDED, show(wf, engine)
    if parent == "SUSPENDED":
        assert by_ref(wf, "plan").status == S.SUSPENDED, show(wf, engine)
        file_queue.push(
            SignalStage(
                execution_type=wf.type.value,
                execution_id=wid,
                stage_id=plan.id,
                signal_name="go",
                persistent=True,
            )
        )
        wf = engine.drive(wid, timeout=6, idle=1.0)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran == ["plan_instance_1", "after"], show(wf, engine)
