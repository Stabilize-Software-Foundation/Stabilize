from __future__ import annotations

import itertools
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import RestartStage, StartWorkflow
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from tests.flow_engine import Engine, by_ref, show, stage, tasks

NUMBERS = itertools.count()


class FamilyBuilder(StageDefinitionBuilder):
    """Adds the children that the stage's context names for each place."""

    type = "reentry_family"

    def _add(self, parent: StageExecution, graph: Any, place: str) -> None:
        for name in parent.context.get(place) or ():
            ref = f"{name}-{next(NUMBERS)}" if parent.context.get("generated") else name
            nested = {"before": parent.context.get("nested")} if place == "before" else {}
            work = tasks([parent.context.get(f"{place}_task", "named")])
            child = StageExecution(ref_id=ref, name=name, type="reentry_family", tasks=work, context=nested)
            graph.append(child)

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "after")

    def on_failure_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "on_failure")


class Named(Task):
    ran: list[str] = []

    def execute(self, s: StageExecution) -> TaskResult:
        Named.ran.append(s.name)
        return TaskResult.success()


class FailsFirst(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        Named.ran.append(s.name)
        return TaskResult.terminal("the first pass") if Named.ran.count(s.name) == 1 else TaskResult.success()


class RetryParent(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        Named.ran.append(s.name)
        return TaskResult.jump_to("p")


class BackTwice(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        Named.ran.append(s.name)
        return TaskResult.jump_to("p") if Named.ran.count(s.name) < 3 else TaskResult.success()


@pytest.fixture
def engine(repository: Any, queue: Any) -> Engine:
    Named.ran = []
    register_builder(FamilyBuilder())
    registered = {"named": Named(), "fails_first": FailsFirst(), "back": BackTwice(), "retry": RetryParent()}
    return Engine(repository, queue, registered)


def _parent(names: str = "named", **context: Any) -> StageExecution:
    return stage("p", names, type="reentry_family", context=context)


def _restart(engine: Engine, wf: Workflow, ref_id: str) -> Workflow:
    engine.queue.push(
        RestartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=by_ref(wf, ref_id).id),
    )
    while engine.processor.process_one():
        pass
    return engine.store.retrieve(wf.id)


@pytest.mark.parametrize("generated", [False, True], ids=["fixed", "generated"])
def test_each_pass_of_a_jump_runs_the_before_stages_once(engine: Engine, generated: bool) -> None:
    parent = _parent(before=["setup", "check"], after=["clean"], generated=generated)
    wf = engine.run([parent, stage("back", "back", {"p"})], timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert Named.ran == ["setup", "check", "p", "clean", "back"] * 3, Named.ran
    assert len(wf.stages) == 5, show(wf)


@pytest.mark.parametrize("generated", [False, True], ids=["fixed", "generated"])
def test_a_restart_runs_the_before_stages_once_more(engine: Engine, generated: bool) -> None:
    wf = engine.run([_parent(before=["setup"], after=["clean"], generated=generated)], timeout=10)
    wf = _restart(engine, wf, "p")
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert Named.ran == ["setup", "p", "clean"] * 2, Named.ran


def test_a_restart_of_an_ended_workflow_starts_what_was_about_to_start(engine: Engine) -> None:
    stages = [stage("a", "mark"), stage("b", "mark"), stage("c", "mark", {"b"}), stage("d", "mark", {"a", "c"})]
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    wf.status = S.TERMINAL
    for ref, status in (("a", S.TERMINAL), ("b", S.SUCCEEDED)):
        one = by_ref(wf, ref)
        one.status = one.tasks[0].status = status
    engine.store.store(wf)
    wf = _restart(engine, wf, "a")
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert sorted(engine.mark.ran) == ["a", "c", "d"], show(wf, engine)


@pytest.mark.parametrize("ended", [S.CANCELED, S.TERMINAL], ids=lambda s: s.name)
def test_a_restart_of_a_stage_that_can_never_start_ends_the_workflow_again(engine: Engine, ended: S) -> None:
    stages = [stage("a", "mark"), stage("b", "mark", {"a"}), stage("c", "mark", {"b"})]
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    wf.status = ended
    for ref, status in (("a", ended), ("c", S.SUCCEEDED)):
        one = by_ref(wf, ref)
        one.status = one.tasks[0].status = status
    engine.store.store(wf)
    wf = _restart(engine, wf, "c")
    assert wf.status == ended, show(wf, engine)
    assert (by_ref(wf, "c").status, engine.mark.ran) == (S.NOT_STARTED, []), show(wf, engine)


def test_a_failed_stage_leaves_no_cancellation_that_could_meet_its_restart(engine: Engine) -> None:
    wf = Workflow.create(application="repro", name="repro", stages=[stage("a", "fails_first")])
    engine.store.store(wf)
    engine.queue.push(StartWorkflow(execution_type=wf.type.value, execution_id=wf.id))
    while engine.store.retrieve(wf.id).stages[0].status != S.TERMINAL:
        assert engine.processor.process_one()
    waiting = [type(message).__name__ for message in iter(engine.queue.poll_one, None)]
    assert waiting == ["CompleteWorkflow"]


@pytest.mark.parametrize(("restarted", "runs"), [("merge", 2), ("other", 1)], ids=["merge", "left_out"])
def test_a_restart_keeps_the_choice_of_the_split_before_a_merge(engine: Engine, restarted: str, runs: int) -> None:
    choice = {"a": "True", "merge": "False", "other": "False"}
    stages = [
        stage("root", "mark", split_type=SplitType.OR, split_conditions=choice),
        stage("a", "mark", {"root"}),
        stage("other", "mark", {"root"}),
        stage("merge", "mark", {"root", "a"}, join_type=JoinType.MULTI_MERGE),
    ]
    wf = engine.run(stages, timeout=10)
    assert engine.mark.ran == ["root", "a", "merge"], show(wf, engine)
    wf = _restart(engine, wf, restarted)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran.count(restarted) == runs, show(wf, engine)


class Round(Task):
    def __init__(self) -> None:
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        return TaskResult.success(outputs={"round": self.runs})


class ThreePasses(Task):
    def __init__(self) -> None:
        self.read: list[Any] = []

    def execute(self, s: StageExecution) -> TaskResult:
        self.read.append((s.context.get("from_a"), "from_b" in s.context))
        return TaskResult.jump_to("x") if len(self.read) < 3 else TaskResult.success()


@pytest.mark.parametrize("declared", [None, "mine"])
def test_a_pass_reads_nothing_from_a_branch_that_it_leaves_out(repository: Any, queue: Any, declared: Any) -> None:
    passes = ThreePasses()
    engine = Engine(repository, queue, {"round": Round(), "passes": passes})
    context = {"from_a": declared} if declared else {}
    stages = [
        stage("x", "round", split_type=SplitType.OR, split_conditions={"a": "round < 3", "b": "round == 3"}),
        stage("a", "mark", {"x"}),
        stage("b", "mark", {"x"}),
        stage("join", "passes", {"a", "b"}, context, join_type=JoinType.OR),
    ]
    wf = engine.run(stages, timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran == ["a", "a", "b"], show(wf, engine)
    assert passes.read == [(declared or 1, False), (2, False), (declared, True)]


@pytest.mark.parametrize("again", ["jump", "restart"])
def test_the_children_of_a_child_run_again_too(engine: Engine, again: str) -> None:
    stages = [_parent(before=["setup"], nested=["download"])]
    if again == "jump":
        stages.append(stage("back", "back", {"p"}))
    wf = engine.run(stages, timeout=10)
    if again == "restart":
        wf = _restart(engine, wf, "p")
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    one_pass = ["download", "setup", "p"]
    assert Named.ran == ([*one_pass, "back"] * 3 if again == "jump" else one_pass * 2), Named.ran


def test_a_retry_from_an_on_failure_stage_does_not_run_that_stage_again(engine: Engine) -> None:
    parent = _parent("fails_first", on_failure=["rollback"], after=["clean"], on_failure_task="retry")
    wf = engine.run([parent, stage("end", "named", {"p"})], timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert Named.ran == ["p", "rollback", "p", "clean", "end"], Named.ran
    assert sorted(s.name for s in wf.stages) == ["clean", "end", "p"], show(wf)


def test_each_firing_of_a_multi_merge_runs_its_before_and_after_stages(engine: Engine) -> None:
    merge = stage(
        "merge",
        "named",
        {"a", "b"},
        type="reentry_family",
        context={"before": ["setup"], "after": ["clean"]},
        join_type=JoinType.MULTI_MERGE,
    )
    wf = engine.run([stage("a", "mark"), stage("b", "mark"), merge], timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert Named.ran == ["setup", "merge", "clean"] * 2, Named.ran
