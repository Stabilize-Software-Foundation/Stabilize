from __future__ import annotations

import threading
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskResult, Workflow
from stabilize.models.stage import SyntheticStageOwner as Owner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelStage, CompleteStage, StartStage
from stabilize.recovery import recover_on_startup
from stabilize.recovery_plan import plan_running_workflow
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


class ChainedStageBuilder(ComboStageBuilder):
    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        needs: set[str] = set()
        for name, impl in self.before:
            child = StageExecution.create_synthetic(type="repro", name=name, parent=stage, owner=Owner.STAGE_BEFORE)
            child.tasks = tasks([impl])
            child.requisite_stage_ref_ids = needs
            needs = {child.ref_id}
            graph.add(child)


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
WATCHED: list[str] = []


class Named(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        RAN.append(s.name)
        return TaskResult.success()


class Watch(Task):
    def __init__(self, store: Any) -> None:
        self.store = store

    def execute(self, s: StageExecution) -> TaskResult:
        stages = self.store.retrieve(s.execution.id).stages
        WATCHED.append(next(p for p in stages if p.ref_id == "p").status.name)
        return TaskResult.success()


@pytest.fixture
def engine(file_repository: Any, file_queue: Any) -> Engine:
    RAN.clear()
    ComboStageBuilder.before = []
    ComboStageBuilder.after = []
    ComboStageBuilder.failure = []
    register_builder(ComboStageBuilder())
    registered: dict[str, Any] = {"fail": Fail(), "hold": Wait(), "named": Named(), "softfail": SoftFail()}
    registered["watch"] = Watch(file_repository)
    return Engine(file_repository, file_queue, registered)


def _parent(context: dict[str, Any] | None = None) -> StageExecution:
    return StageExecution(ref_id="p", name="p", type="combo", context=context or {})


def _names(wf: Any) -> str:
    return " ".join(sorted(f"{s.name}={s.status.name}" for s in wf.stages))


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


def test_a_canceled_parent_leaves_no_child_behind(engine: Engine) -> None:
    register_builder(ChainedStageBuilder())
    ComboStageBuilder.before = [("first", "hold"), ("second", "named")]
    wf = engine.run([StageExecution(ref_id="p", name="p", type="chained")])
    first = next(s for s in wf.stages if s.name == "first")
    assert first.status == S.SUSPENDED, _names(wf)
    engine.queue.push(CancelStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=first.id))
    ended = engine.drive(wf.id)
    assert {s.name for s in ended.stages if s.status == S.CANCELED} == {"p", "first", "second"}, _names(ended)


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


def test_recovery_ends_a_stage_whose_planning_failed(repository: Any, queue: Any) -> None:
    class Unplanned(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "unplanned"

        def before_stages(self, stage: StageExecution, graph: Any) -> None:
            raise RuntimeError("cannot plan")

    register_builder(Unplanned())
    eng = Engine(repository, queue, {})
    handler = eng.processor._handlers[CompleteStage]
    original = handler.handle
    handler.handle = lambda message: None
    left = eng.run([stage("bad", "mark", type="unplanned")])
    assert by_ref(left, "bad").status == S.RUNNING, show(left, eng)
    handler.handle = original
    recover_on_startup(repository, queue)
    ended = eng.drive(left.id)
    assert eng.mark.ran == [], f"recovery ran the tasks of a stage without a plan: {show(ended, eng)}"
    assert ended.status == S.TERMINAL, show(ended, eng)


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
    names = _names(wf)
    assert wf.status == (S.TERMINAL if fault else S.SUCCEEDED), names
    assert by_ref(wf, "p").status == wf.status, names


@pytest.mark.parametrize("soft", [False, True])
def test_a_before_stage_does_not_run_after_its_parent_ended(engine: Engine, soft: bool) -> None:
    WATCHED.clear()
    ComboStageBuilder.before = [("setup", "fail"), ("later", "watch")]
    context = {"continuePipelineOnFailure": True} if soft else {}
    wf = engine.run([_parent(context), stage("next", ["mark"] * 3, {"p"})])
    assert by_ref(wf, "p").status == (S.FAILED_CONTINUE if soft else S.TERMINAL), _names(wf)
    assert set(WATCHED) <= {"RUNNING"}, f"a before-stage ran while its parent was {WATCHED}: {_names(wf)}"


@pytest.mark.parametrize("core", ["RUNNING", "SUCCEEDED"])
def test_recovery_leaves_an_after_stage_to_its_parent(repository: Any, queue: Any, core: str) -> None:
    parent = stage("p", "mark")
    child = StageExecution.create_synthetic(type="repro", name="tidy", parent=parent, owner=Owner.STAGE_AFTER)
    child.tasks = tasks(["mark"])
    wf = Workflow.create(application="repro", name="x", stages=[parent, child])
    wf.status = parent.status = S.RUNNING
    parent.start_time = 1
    parent.tasks[0].status = S[core]
    repository.store(wf)
    stored = repository.retrieve(wf.id)
    tidy = next(s.id for s in stored.stages if s.name == "tidy")
    planned = [m.stage_id for m in plan_running_workflow(stored, queue, repository) if isinstance(m, StartStage)]
    assert (tidy in planned) == (core == "SUCCEEDED"), f"parent task {core}: {planned}"


@pytest.mark.parametrize("phase", ["before", "after"])
@pytest.mark.parametrize("siblings_continue", [True, False])
def test_a_soft_failed_child_does_not_strand_the_child_behind_it(
    repository: Any, queue: Any, phase: str, siblings_continue: bool
) -> None:
    class Chain(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "chained_children"

        def _chain(self, stage: StageExecution, graph: Any, owner: Owner) -> None:
            first = StageExecution.create_synthetic(type="repro", name="first", parent=stage, owner=owner)
            first.tasks = tasks(["softfail"])
            first.context["allowSiblingStagesToContinueOnFailure"] = siblings_continue
            second = StageExecution.create_synthetic(type="repro", name="second", parent=stage, owner=owner)
            second.tasks = tasks(["named"])
            graph.add(first)
            graph.append(second)

        def before_stages(self, stage: StageExecution, graph: Any) -> None:
            if phase == "before":
                self._chain(stage, graph, Owner.STAGE_BEFORE)

        def after_stages(self, stage: StageExecution, graph: Any) -> None:
            if phase == "after":
                self._chain(stage, graph, Owner.STAGE_AFTER)

    RAN.clear()
    register_builder(Chain())
    eng = Engine(repository, queue, {"softfail": SoftFail(), "named": Named()}, max_stage_wait_retries=100000)
    wf = eng.run([stage("p", "mark", type="chained_children"), stage("next", "mark", {"p"})], timeout=8)
    assert wf.status == S.SUCCEEDED, _names(wf)
    assert eng.mark.ran == ["p", "next"], _names(wf)
    assert RAN == (["second"] if siblings_continue else []), _names(wf)


@pytest.mark.parametrize("child", ["hold", "named"])
def test_a_repeated_completion_leaves_a_parent_with_a_suspended_child_open(engine: Engine, child: str) -> None:
    ComboStageBuilder.before = [("setup", child)]
    workflow_id = engine.start([_parent()])
    wf = engine.drive(workflow_id)
    parent = by_ref(wf, "p")
    engine.queue.push(CompleteStage(execution_type="PIPELINE", execution_id=workflow_id, stage_id=parent.id))
    wf = engine.drive(workflow_id)
    expected = S.RUNNING if child == "hold" else S.SUCCEEDED
    assert by_ref(wf, "p").status == expected, _names(wf)
    assert wf.status == expected, _names(wf)
