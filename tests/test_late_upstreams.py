from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, Workflow
from stabilize.dag.graph import StageGraphBuilder
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.stage import SyntheticStageOwner as Owner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteWorkflow, ContinueParentStage, StartStage
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage, tasks

ONE_OF_TWO = [JoinType.DISCRIMINATOR, JoinType.N_OF_M]


class AfterTheJoin(RetryableTask):
    """Completes once the stage named "join" has completed."""

    def __init__(self, store: Any) -> None:
        self.store = store

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        stages = self.store.retrieve(s.execution.id).stages
        done = any(other.name == "join" and other.status.is_complete for other in stages)
        return TaskResult.success() if done else TaskResult.running()


class JoinedChildrenBuilder(StageDefinitionBuilder):
    type = "joined_children"

    def _children(self, parent: StageExecution, graph: Any, place: str) -> None:
        if parent.context["place"] != place:
            return
        quick = StageExecution(ref_id=f"{parent.ref_id}-quick", name="quick", type="repro", tasks=tasks(["mark"]))
        late = StageExecution(ref_id=f"{parent.ref_id}-late", name="late", type="repro", tasks=tasks(["late"]))
        join = StageExecution(
            ref_id=f"{parent.ref_id}-join",
            name="join",
            type="repro",
            requisite_stage_ref_ids={quick.ref_id, late.ref_id},
            join_type=JoinType[parent.context["join"]],
            join_threshold=1,
            tasks=tasks(["mark"]),
        )
        for child in (quick, late, join):
            graph.add(child)

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._children(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._children(stage, graph, "after")


@pytest.fixture
def engine(file_repository: Any, file_queue: Any) -> Engine:
    register_builder(JoinedChildrenBuilder())
    return Engine(file_repository, file_queue, {"late": AfterTheJoin(file_repository)})


def _joined(join: JoinType, needs: set[str]) -> StageExecution:
    return stage("join", "mark", needs, join_type=join, join_threshold=1)


def test_a_multi_merge_runs_for_an_upstream_that_completes_after_it(engine: Engine) -> None:
    stages = [
        stage("quick", "mark"),
        stage("late", "late"),
        _joined(JoinType.MULTI_MERGE, {"quick", "late"}),
        stage("end", "mark", {"join"}),
    ]
    wf = engine.run(stages, timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran.count("join") == 2, show(wf, engine)
    assert engine.mark.ran.count("end") == 1, show(wf, engine)
    context = by_ref(wf, "join").context
    assert (context["_mm_consumed"], [f["trigger"] for f in context["_mm_firings"]]) == (["quick", "late"], ["quick"])


@pytest.mark.parametrize("canceled", [False, True])
def test_a_workflow_does_not_complete_before_an_outstanding_firing(engine: Engine, canceled: bool) -> None:
    stages = [stage("quick", "mark"), stage("late", "mark"), _joined(JoinType.MULTI_MERGE, {"quick", "late"})]
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    for one in wf.stages:
        one.status = S.SUCCEEDED
        for task in one.tasks:
            task.status = S.SUCCEEDED
    by_ref(wf, "join").context["_mm_consumed"] = ["quick"]
    wf.status = S.RUNNING
    engine.store.store(wf)
    if canceled:
        engine.store.cancel(wf.id, "a user", "no longer needed")
    engine.queue.push(CompleteWorkflow(execution_type=wf.type.value, execution_id=wf.id))
    ended = engine.drive(wf.id, timeout=10)
    assert ended.status == (S.CANCELED if canceled else S.SUCCEEDED), show(ended, engine)
    assert engine.mark.ran == ([] if canceled else ["join"]), show(ended, engine)


@pytest.mark.parametrize("join", ONE_OF_TWO, ids=lambda j: j.value)
def test_a_split_may_leave_out_its_own_edge_into_a_join(engine: Engine, join: JoinType) -> None:
    first = stage("first", "mark", split_type=SplitType.OR, split_conditions={"join": "1 == 2", "other": "1 == 1"})
    wf = engine.run([first, stage("other", "mark", {"first"}), _joined(join, {"first", "other"})], timeout=6)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran == ["first", "other", "join"], show(wf, engine)
    assert by_ref(wf, "join").context["_completed_branches"] == ["other"]


@pytest.mark.parametrize("join", [*ONE_OF_TWO, JoinType.MULTI_MERGE], ids=lambda j: j.value)
@pytest.mark.parametrize("place", ["before", "after"])
def test_a_parent_goes_on_when_a_branch_ends_after_the_join_of_its_children(
    engine: Engine, place: str, join: JoinType
) -> None:
    parent = stage("p", "mark", type="joined_children", context={"place": place, "join": join.name})
    wf = engine.run([parent], timeout=6)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran.count("p-join") == (2 if join == JoinType.MULTI_MERGE else 1), show(wf, engine)
    assert engine.mark.ran.count("p") == 1, show(wf, engine)


@pytest.mark.parametrize("owner", [Owner.STAGE_BEFORE, Owner.STAGE_AFTER], ids=["before", "after"])
def test_a_parent_waits_for_the_outstanding_firing_of_a_child(engine: Engine, owner: Owner) -> None:
    parent = stage("p", "mark")
    wf = Workflow.create(application="repro", name="repro", stages=[parent, stage("end", "mark", {"p"})])
    wf.status = parent.status = S.RUNNING
    parent.start_time = 1
    if owner == Owner.STAGE_AFTER:
        parent.tasks[0].status = S.SUCCEEDED
    for ref, needs in (("quick", set()), ("late", set()), ("join", {"quick", "late"})):
        child = StageExecution.create_synthetic(type="repro", name=ref, parent=parent, owner=owner)
        child.ref_id, child.requisite_stage_ref_ids, child.tasks = ref, needs, tasks(["mark"])
        child.status = child.tasks[0].status = S.SUCCEEDED
        if ref == "join":
            child.join_type, child.context["_mm_consumed"] = JoinType.MULTI_MERGE, ["quick"]
        wf.stages.append(child)
    engine.store.store(wf)
    kind = {"execution_type": wf.type.value, "execution_id": wf.id}
    engine.queue.push(ContinueParentStage(**kind, stage_id=parent.id, phase=owner))
    engine.queue.push(StartStage(**kind, stage_id=by_ref(wf, "join").id), timedelta(milliseconds=300))
    ended = engine.drive(wf.id, timeout=10)
    assert ended.status == S.SUCCEEDED, show(ended, engine)
    own = ["p"] if owner == Owner.STAGE_BEFORE else []
    assert engine.mark.ran == ["join", *own, "end"], show(ended, engine)


def test_stages_appended_to_a_graph_follow_one_another() -> None:
    parent = stage("p", "mark")
    Workflow.create(application="repro", name="repro", stages=[parent])
    graph = StageGraphBuilder.after_stages(parent, {"earlier"})
    children = [stage(ref, "mark") for ref in ("a", "b", "c")]
    for child in children:
        assert graph.append(child) is graph
    assert [child.requisite_stage_ref_ids for child in children] == [{"earlier"}, {"a"}, {"b"}]
    assert {child.parent_stage_id for child in graph.build()} == {parent.id}
