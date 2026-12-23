from __future__ import annotations

import logging
import time
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskRegistry, TaskResult
from stabilize.models.stage import JoinType
from stabilize.models.stage import SyntheticStageOwner as Owner
from stabilize.models.status import WorkflowStatus as S
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.loop_builder import LoopBuilder
from tests.repro.h import Engine, by_ref, show, stage, tasks
from tests.repro.test_loops import Body


@pytest.mark.parametrize("name", ["wait", "noop", "timer", "mine"])
def test_c67_a_registered_name_wins_over_a_builtin_alias(name: str) -> None:
    class Own(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success()

    registry = TaskRegistry()
    registry.register(name, Own)
    assert isinstance(registry.get(name), Own), type(registry.get(name)).__name__


@pytest.mark.parametrize("fault", ["none", "unknown_reducer", "builder"])
@pytest.mark.parametrize("with_tasks", [True, False])
def test_c68_a_planning_failure_ends_the_stage(repository: Any, queue: Any, fault: str, with_tasks: bool) -> None:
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
def test_c69_a_child_whose_completion_raises_ends_its_parent(repository: Any, queue: Any, phase: str, fault: bool) -> None:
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


def test_c04e_an_exhausted_inner_loop_gets_its_budget_on_every_outer_pass(repository: Any, queue: Any) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    inner = LoopBuilder.while_loop("done == False", [stage("body", "body")], "IN", 2)
    wf = eng.run(LoopBuilder.while_loop("iteration_count < 3", inner, "OUT", 10, {"done": False}), timeout=60)
    assert body.runs == 6, f"runs={body.runs} {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED


def test_c05b_an_outer_loop_stops_at_its_own_max_iterations(repository: Any, queue: Any) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    inner = LoopBuilder.while_loop("done == False", [stage("body", "body")], "IN", 1)
    wf = eng.run(LoopBuilder.while_loop("done == False", inner, "OUT", 5, {"done": False}), timeout=60)
    assert body.runs == 5, f"runs={body.runs} {show(wf, eng)}"


def test_c16_a_loop_body_keeps_its_declared_graph() -> None:
    body = [stage("a", "mark"), stage("b", "mark", {"a"}), stage("c", "mark", {"a"}), stage("d", "mark", {"b", "c"})]
    built = {s.ref_id: set(s.requisite_stage_ref_ids) for s in LoopBuilder.while_loop("n < 1", body, "L", 3)}
    assert built["c"] == {"a"} and built["d"] == {"b", "c"}, built


def test_c07b_a_disabled_member_that_settled_earlier_does_not_decide_the_choice(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, {"stageEnabled": False}, deferred_choice_group="g"),
            stage("slow", ["mark"] * 5, {"root"}),
            stage("b", "mark", {"slow"}, deferred_choice_group="g"),
        ]
    )
    assert by_ref(wf, "a").status == S.SKIPPED
    assert "b" in eng.mark.ran, show(wf, eng)


@pytest.mark.parametrize("live", [True, False])
def test_c07c_a_member_that_started_still_decides_the_choice(repository: Any, queue: Any, live: bool) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, deferred_choice_group="g" if live else None),
            stage("slow", ["mark"] * 5, {"root"}),
            stage("b", "mark", {"slow"}, deferred_choice_group="g"),
        ]
    )
    assert ("b" in eng.mark.ran) == (not live), show(wf, eng)


@pytest.mark.parametrize("join", ["DISCRIMINATOR", "OR", "MULTI_MERGE", "AND"])
def test_c19_recovery_uses_the_join_rule(repository: Any, queue: Any, join: str) -> None:
    from stabilize import Workflow
    from stabilize.recovery_rules import can_start

    wf = Workflow.create(
        application="repro",
        name="x",
        stages=[stage("a", "mark"), stage("b", "mark"), stage("j", "mark", {"a", "b"}, join_type=JoinType[join])],
    )
    by_ref(wf, "a").status = S.SUCCEEDED
    by_ref(wf, "b").status = S.RUNNING
    by_ref(wf, "j").context.update({"_activated_branches": ["a"]} if join == "OR" else {})
    assert can_start(by_ref(wf, "j"), wf) == (join != "AND")


def test_c45_the_launcher_reads_the_join_and_split_of_a_stage(repository: Any, queue: Any) -> None:
    from stabilize import Orchestrator
    from stabilize.launcher import WorkflowLauncher

    launcher = WorkflowLauncher(repository, Orchestrator(queue, store=repository))
    wf = launcher.parse_execution(
        {"stages": [{"refId": "a", "type": "x"}, {"refId": "b", "type": "x"},
                    {"refId": "j", "type": "x", "requisiteStageRefIds": ["a", "b"], "joinType": "N_OF_M", "joinThreshold": 1, "mutexKey": "m"}]}
    )
    j = by_ref(wf, "j")
    assert (j.join_type, j.join_threshold, j.mutex_key) == (JoinType.N_OF_M, 1, "m"), (j.join_type, j.join_threshold, j.mutex_key, j.context)


def test_c65_a_failing_event_does_not_redeliver_the_events_before_it(tmp_path: Any) -> None:
    from stabilize.events import SqliteEventStore
    from stabilize.events.base import EntityType, Event, EventType
    from stabilize.events.subscriptions import SubscriptionManager

    events = SqliteEventStore(f"sqlite:///{tmp_path}/e.db", create_tables=True)
    for i in range(10):
        events.append(Event(event_type=EventType.CUSTOM, entity_type=EntityType.WORKFLOW, entity_id="w", workflow_id="w", data={"i": i}))
    got: list[int] = []
    failures: list[int] = []

    def handler(event: Event) -> None:
        if event.data["i"] == 5 and len(failures) < 3:
            failures.append(1)
            raise ConnectionError("down")
        got.append(event.data["i"])

    manager = SubscriptionManager(events, poll_interval=0.05)
    manager.create_subscription("s", handler, start_from="beginning")
    manager.start()
    try:
        deadline = time.monotonic() + 10
        while len(set(got)) < 10 and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        manager.stop()
    assert len(failures) == 3
    assert got == list(range(10)), got


@pytest.mark.parametrize("status", ["RUNNING", "running", "NOPE"])
def test_c66_a_milestone_status_name_is_checked_when_the_workflow_is_built(status: str) -> None:
    from stabilize import Workflow

    def build() -> Any:
        return Workflow.create(
            application="r", name="x",
            stages=[stage("a", "mark"), stage("g", "mark", milestone_ref_id="a", milestone_status=status)],
        )

    if status == "RUNNING":
        build()
        return
    with pytest.raises(ValueError):
        build()


@pytest.mark.parametrize("ref", ["present", "missing"])
def test_c70_a_milestone_reference_to_a_missing_stage(repository: Any, queue: Any, ref: str, caplog: Any) -> None:
    eng = Engine(repository, queue, {})
    caplog.set_level(logging.WARNING)
    wf = eng.run([stage("a", "mark"), stage("g", "mark", {"a"}, milestone_ref_id="a" if ref == "present" else "zz", milestone_status="SUCCEEDED")])
    assert ("g" in eng.mark.ran) == (ref == "present"), show(wf, eng)
