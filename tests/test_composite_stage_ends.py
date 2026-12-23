from __future__ import annotations

import threading
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskResult
from stabilize.models.stage import SyntheticStageOwner as Owner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteStage
from stabilize.recovery import recover_on_startup
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from tests.flow_engine import Engine, by_ref, show, stage, tasks


class ComboStageBuilder(StageDefinitionBuilder):
    before: list[tuple[str, str]] = []
    after: list[tuple[str, str]] = []
    failure: list[tuple[str, str]] = []

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return tasks(["mark"])

    def _add(self, stage: StageExecution, graph: Any, spec: list[tuple[str, str]], owner: Owner) -> None:
        for name, impl in spec:
            child = StageExecution.create_synthetic(type="repro", name=name, parent=stage, owner=owner)
            child.tasks = tasks([impl])
            graph.add(child)

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.before, Owner.STAGE_BEFORE)

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.after, Owner.STAGE_AFTER)

    def on_failure_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.failure, Owner.STAGE_AFTER)


class Fail(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("child failed")


class Wait(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.suspend()


class SoftFail(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.failed_continue("soft")


RAN: list[str] = []


class Named(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        RAN.append(s.name)
        return TaskResult.success()


@pytest.fixture
def engine(file_repository: Any, file_queue: Any) -> Engine:
    RAN.clear()
    ComboStageBuilder.before = []
    ComboStageBuilder.after = []
    ComboStageBuilder.failure = []
    register_builder(ComboStageBuilder())
    registered = {"fail": Fail(), "hold": Wait(), "named": Named(), "softfail": SoftFail()}
    return Engine(file_repository, file_queue, registered)


def _parent(context: dict[str, Any] | None = None) -> StageExecution:
    return StageExecution(ref_id="p", name="p", type="combo", context=context or {})


def _names(wf: Any) -> str:
    return " ".join(f"{s.name}={s.status.name}" for s in wf.stages)


@pytest.mark.parametrize("quick", ["named", "softfail"])
def test_a_suspended_after_stage_keeps_its_parent_open(engine: Engine, quick: str) -> None:
    ComboStageBuilder.after = [("waits", "hold"), ("quick", quick)]
    wf = engine.run([_parent()])
    assert next(s for s in wf.stages if s.name == "waits").status == S.SUSPENDED, _names(wf)
    assert wf.status == S.RUNNING, _names(wf)
    assert by_ref(wf, "p").status == S.RUNNING, _names(wf)


@pytest.mark.parametrize("fails_in", ["task", "before"])
def test_continue_on_failure_covers_a_failed_before_stage(engine: Engine, fails_in: str) -> None:
    ctx = {"continuePipelineOnFailure": True}
    if fails_in == "before":
        ComboStageBuilder.before = [("setup", "fail")]
        parent = _parent(ctx)
    else:
        parent = stage("p", "fail", context=ctx)
    wf = engine.run([parent, stage("next", "mark", {"p"})])
    assert by_ref(wf, "p").status == S.FAILED_CONTINUE, _names(wf)
    assert wf.status == S.SUCCEEDED and "next" in engine.mark.ran, _names(wf)


@pytest.mark.parametrize("fails_in", ["before"])
def test_on_failure_stages_run_after_a_failed_before_stage(engine: Engine, fails_in: str) -> None:
    ComboStageBuilder.before = [("setup", "fail")]
    ComboStageBuilder.failure = [("cleanup", "named")]
    wf = engine.run([_parent()])
    assert "cleanup" in RAN, _names(wf)
    assert wf.status == S.TERMINAL, _names(wf)


def test_no_child_is_left_live_when_its_parent_halts(engine: Engine) -> None:
    ComboStageBuilder.before = [("waits", "hold"), ("setup", "fail")]
    wf = engine.run([_parent()])
    assert wf.status == S.TERMINAL, _names(wf)
    assert all(s.status.is_complete for s in wf.stages if s.name != "p"), _names(wf)


def test_recovery_does_not_run_tasks_after_a_failed_before_stage(engine: Engine) -> None:
    ComboStageBuilder.before = [("setup", "fail")]
    handler = engine.processor._handlers[CompleteStage]
    original = handler.handle
    swept: list[str] = []

    def handle(message: Any) -> None:
        target = engine.store.retrieve_stage(message.stage_id)
        if target.name == "p" and not swept:
            swept.append("sweep")

            def other_worker() -> None:
                recover_on_startup(engine.store, engine.queue)
                for _ in range(6):
                    engine.processor.process_one()

            worker = threading.Thread(target=other_worker)
            worker.start()
            worker.join(20)
        original(message)

    handler.handle = handle
    wf = engine.run([_parent()])
    assert swept
    assert "p" not in engine.mark.ran, _names(wf)
    assert wf.status == S.TERMINAL, _names(wf)


@pytest.mark.parametrize("fault", ["none", "unknown_reducer", "builder"])
@pytest.mark.parametrize("with_tasks", [True, False])
def test_a_planning_failure_ends_the_stage(repository: Any, queue: Any, fault: str, with_tasks: bool) -> None:
    class Broken(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "broken_before"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            if fault == "builder" and not with_tasks:
                raise RuntimeError("cannot plan")
            return tasks(["mark"])

        def before_stages(self, stage: StageExecution, graph: Any) -> None:
            if fault == "builder":
                raise RuntimeError("cannot plan")

    register_builder(Broken())
    eng = Engine(repository, queue, {})
    kw: dict[str, Any] = {"output_reducers": {"from_a": "no_such_reducer"}} if fault == "unknown_reducer" else {}
    bad = stage("bad", "mark", {"a"}, type="broken_before", **kw)
    if not with_tasks:
        bad.tasks = []
    wf = eng.run([stage("a", "mark"), bad], timeout=8)
    assert wf.status == (S.SUCCEEDED if fault == "none" else S.TERMINAL), show(wf, eng)
    assert ("bad" in eng.mark.ran) == (fault == "none")


@pytest.mark.parametrize("phase", ["before", "after"])
@pytest.mark.parametrize("fault", [False, True])
def test_a_child_whose_completion_raises_ends_its_parent(repository: Any, queue: Any, phase: str, fault: bool) -> None:
    class Child(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "broken_child"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            return tasks(["mark"])

        def after_stages(self, stage: StageExecution, graph: Any) -> None:
            if fault:
                raise RuntimeError("cannot plan the after stages")

    class Parent(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "parent_of_broken"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            return tasks(["mark"])

        def _child(self, stage: StageExecution, graph: Any, owner: Owner) -> None:
            child = StageExecution.create_synthetic(type="broken_child", name="child", parent=stage, owner=owner)
            child.tasks = tasks(["mark"])
            graph.add(child)

        def before_stages(self, stage: StageExecution, graph: Any) -> None:
            if phase == "before":
                self._child(stage, graph, Owner.STAGE_BEFORE)

        def after_stages(self, stage: StageExecution, graph: Any) -> None:
            if phase == "after":
                self._child(stage, graph, Owner.STAGE_AFTER)

    register_builder(Child())
    register_builder(Parent())
    eng = Engine(repository, queue, {}, max_stage_wait_retries=100000)
    wf = eng.run([StageExecution(ref_id="p", name="p", type="parent_of_broken")], timeout=8)
    names = " ".join(f"{s.name}={s.status.name}" for s in wf.stages)
    assert wf.status == (S.TERMINAL if fault else S.SUCCEEDED), names
    assert by_ref(wf, "p").status == wf.status, names


@pytest.mark.parametrize("soft", [False, True])
def test_a_before_stage_does_not_run_after_its_parent_ended(engine: Engine, soft: bool) -> None:
    seen: list[str] = []

    class Watch(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            stages = engine.store.retrieve(s.execution.id).stages
            seen.append(next(p for p in stages if p.ref_id == "p").status.name)
            return TaskResult.success()

    engine.processor.task_registry.register("watch", Watch())
    ComboStageBuilder.before = [("setup", "fail"), ("later", "watch")]
    context = {"continuePipelineOnFailure": True} if soft else {}
    wf = engine.run([_parent(context), stage("next", ["mark"] * 3, {"p"})])
    assert by_ref(wf, "p").status == (S.FAILED_CONTINUE if soft else S.TERMINAL), _names(wf)
    assert set(seen) <= {"RUNNING"}, f"a before-stage ran while its parent was {seen}: {_names(wf)}"
