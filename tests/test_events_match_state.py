"""The event log names every status a stage takes, under the workflow and the person that the change belongs to."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.events import EventReplayer, EventType
from stabilize.hitl import ApprovalTask, approve
from stabilize.models.stage import JoinType, SplitType, SyntheticStageOwner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelStage, CompleteWorkflow, ContinueParentStage, RestartStage
from tests.event_stack import Stack, events_of, open_stack
from tests.flow_engine import Engine, by_ref, show, stage
from tests.test_stopped_branches import Fails, Until


@pytest.fixture
def stack(backend: str, tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[Stack]:
    with open_stack(backend, tmp_path, request) as opened:
        yield opened


class Jumps(Task):
    def __init__(self, target: str) -> None:
        self.target = target

    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.jump_to(self.target)


def _engine(stack: Stack, **more: Any) -> Engine:
    after_one = Until(stack.store, lambda statuses: statuses["one"].is_complete, TaskResult.terminal("meant to stop"))
    return Engine(stack.store, stack.queue, {"fails": Fails(), "approval": ApprovalTask, "stops": after_one, **more})


def _handle(engine: Engine, message: Any) -> None:
    engine.processor._handlers[type(message)].handle(message)


def _handled_until(engine: Engine, wid: str, met: Callable[[Workflow], bool]) -> Workflow:
    for _ in range(400):
        wf = engine.store.retrieve(wid)
        if met(wf):
            return wf
        engine.processor.process_one()
    raise AssertionError(show(engine.store.retrieve(wid), engine))


def _unreachable_threshold(stack: Stack) -> Workflow:
    root = stage("root", "mark", split_type=SplitType.OR, split_conditions={"a": "True", "b": "False"})
    join = stage("join", "mark", {"a", "b"}, join_type=JoinType.N_OF_M, join_threshold=2)
    return _engine(stack).run([root, stage("a", "mark", {"root"}), stage("b", "mark", {"root"}), join])


def _refused_jump(stack: Stack) -> Workflow:
    stages = [stage("source", "jumps"), stage("target", "mark", {"source"})]
    return _engine(stack, jumps=Jumps("target")).run(stages, {"_max_jumps": 0})


def _forward_jump(stack: Stack) -> Workflow:
    stages = [stage("source", "jumps"), stage("passed", "mark", {"source"}), stage("target", "mark", {"passed"})]
    return _engine(stack, jumps=Jumps("target")).run(stages)


def _restart(stack: Stack) -> Workflow:
    engine = _engine(stack)
    wf = engine.run([stage("a", "mark"), stage("b", "mark", {"a"})])
    again = by_ref(wf, "a").id
    _handle(engine, RestartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=again))
    return cast("Workflow", stack.store.retrieve(wf.id))


def _armed_merge(stack: Stack) -> Workflow:
    engine = _engine(stack)
    merge = stage("merge", "mark", {"a", "b"}, join_type=JoinType.MULTI_MERGE)
    wid = engine.start([stage("a", "mark"), stage("b", "mark"), merge])

    def armed(wf: Workflow) -> bool:
        return "merge" in engine.mark.ran and by_ref(wf, "merge").status == S.NOT_STARTED

    return _handled_until(engine, wid, armed)


def _canceled_at_the_end(stack: Stack) -> Workflow:
    engine = _engine(stack)
    wf = Workflow.create(application="repro", name="repro", stages=[stage("other", "mark"), stage("late", "mark")])
    wf.status = S.RUNNING
    stack.store.store(wf)
    stack.store.cancel(wf.id, "ops", "not needed")
    kind = wf.type.value
    stack.queue.push(CancelStage(execution_type=kind, execution_id=wf.id, stage_id=by_ref(wf, "other").id))
    stack.queue.push(CompleteWorkflow(execution_type=kind, execution_id=wf.id))
    return engine.drive(wf.id)


def _choice(ref: str, task: str, needs: set[str] | None = None, **context: Any) -> StageExecution:
    settings = {"deferredChoiceClaim": "on_complete", **context}
    return stage(ref, task, needs, settings, deferred_choice_group="g")


def _choice_nobody_can_win(stack: Stack) -> Workflow:
    slow = stage("slow", "stops", context={"failPipeline": False})
    return _engine(stack).run([_choice("one", "fails"), slow, _choice("two", "mark", {"slow"})])


def _choice_whose_last_member_is_skipped(stack: Stack) -> Workflow:
    slow = stage("slow", "stops", context={"continuePipelineOnFailure": True})
    skipped = _choice("two", "mark", {"slow"}, stageEnabled=False)
    return _engine(stack).run([_choice("one", "fails"), slow, skipped])


def _child_that_never_starts(stack: Stack) -> Workflow:
    parent = stage("parent", "mark")
    child = stage("child", "mark", parent_stage_id=parent.id, synthetic_stage_owner=SyntheticStageOwner.STAGE_AFTER)
    parent.status, parent.tasks[0].status = S.RUNNING, S.SUCCEEDED
    wf = Workflow.create(application="repro", name="repro", stages=[parent, child])
    wf.status = S.RUNNING
    stack.store.store(wf)
    engine = Engine(stack.store, stack.queue, {}, max_stage_wait_retries=0)
    after = SyntheticStageOwner.STAGE_AFTER
    _handle(
        engine,
        ContinueParentStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=parent.id, phase=after),
    )
    return cast("Workflow", stack.store.retrieve(wf.id))


Flow = Callable[[Stack], Workflow]
ENDS: dict[str, tuple[Flow, str, S, EventType, str | None]] = {
    "threshold": (_unreachable_threshold, "join", S.TERMINAL, EventType.STAGE_FAILED, "need 2"),
    "refused jump": (_refused_jump, "source", S.TERMINAL, EventType.STAGE_FAILED, "Max jump count exceeded: 0/0"),
    "source of a jump": (_forward_jump, "source", S.SUCCEEDED, EventType.STAGE_COMPLETED, None),
    "passed by a jump": (_forward_jump, "passed", S.SKIPPED, EventType.STAGE_SKIPPED, None),
    "canceled": (_canceled_at_the_end, "late", S.CANCELED, EventType.STAGE_CANCELED, None),
    "choice": (_choice_nobody_can_win, "one", S.TERMINAL, EventType.STAGE_FAILED, "meant to fail"),
    "skipped choice": (
        _choice_whose_last_member_is_skipped,
        "one",
        S.TERMINAL,
        EventType.STAGE_FAILED,
        "meant to fail",
    ),
    "children": (_child_that_never_starts, "parent", S.TERMINAL, EventType.STAGE_FAILED, "Exceeded max retries"),
}
RESETS: dict[str, tuple[Flow, str]] = {"restarted": (_restart, "a"), "armed again": (_armed_merge, "merge")}


@pytest.mark.parametrize("how", ENDS)
def test_the_end_of_a_stage_is_an_event_with_its_reason(stack: Stack, how: str) -> None:
    flow, ref, status, event_type, reason = ENDS[how]
    wf = flow(stack)
    ended = by_ref(wf, ref)
    assert ended.status == status, show(wf)
    events = [e for e in events_of(stack, wf.id, event_type) if e.entity_id == ended.id]
    assert len(events) == 1, f"{len(events)} events {event_type.value} for {ref}"
    assert reason is None or reason in events[0].data["error"]


def _statuses(wf: Workflow) -> dict[str, str]:
    return {s.ref_id: s.status.name for s in wf.stages}


def _replayed(stack: Stack, wf: Workflow) -> dict[str, dict[str, Any]]:
    stages = EventReplayer(stack.event_store).rebuild_workflow_state(wf.id)["stages"]
    return {s.ref_id: stages.get(s.id, {}) for s in wf.stages}


@pytest.mark.parametrize("how", [how for how in ENDS if how not in ("passed by a jump", "children")])
def test_a_replay_shows_the_status_a_stage_ended_with(stack: Stack, how: str) -> None:
    wf = ENDS[how][0](stack)
    shown = {ref: one.get("status", "NOT_STARTED") for ref, one in _replayed(stack, wf).items()}
    assert shown == _statuses(wf)


@pytest.mark.parametrize("how", RESETS)
def test_a_replay_shows_a_stage_that_waits_for_its_next_run_as_not_started(stack: Stack, how: str) -> None:
    flow, ref = RESETS[how]
    wf = flow(stack)
    assert by_ref(wf, ref).status == S.NOT_STARTED, show(wf)
    replayed = _replayed(stack, wf)
    assert {name: one.get("status", "NOT_STARTED") for name, one in replayed.items()} == _statuses(wf)
    assert replayed[ref].keys() & {"start_time", "end_time", "outputs"} == set()


def test_an_event_names_the_workflow_and_the_person_of_its_own_message(stack: Stack) -> None:
    engine = _engine(stack)
    wf = engine.run([stage("gate", "approval"), stage("last", "mark", {"gate"})], timeout=4, idle=0.3)
    assert by_ref(wf, "gate").status == S.SUSPENDED, show(wf, engine)
    approve(stack.queue, execution_id=wf.id, stage_id=by_ref(wf, "gate").id, data={}, user="alice")
    engine.drive(wf.id)
    other = engine.run([stage("only", "mark")])
    first = stack.event_store.get_events_for_workflow(wf.id)
    by_alice = {e.metadata.source_handler for e in first if e.metadata.actor == "alice"}
    assert by_alice == {"SignalStageHandler"}
    for ended in (wf, other):
        events = stack.event_store.get_events_for_workflow(ended.id)
        assert {e.metadata.correlation_id for e in events} == {ended.id}
    assert {e.metadata.actor for e in stack.event_store.get_events_for_workflow(other.id)} == {"system"}


def test_a_pause_names_its_own_workflow(stack: Stack) -> None:
    engine = _engine(stack)
    paused = engine.run([stage("gate", "approval")], timeout=4, idle=0.3)
    engine.run([stage("only", "mark")])
    stack.store.pause(paused.id, "ops")
    (event,) = events_of(stack, paused.id, EventType.WORKFLOW_PAUSED)
    assert (event.metadata.correlation_id, event.data["paused_by"]) == (paused.id, "ops")


class Locks(Task):
    """Lets the transaction that saves its result fail once, as a lock of another writer does."""

    def __init__(self, store: Any) -> None:
        self.armed = False
        original = store.transaction

        @contextmanager
        def transaction(*args: Any, **kwargs: Any) -> Iterator[Any]:
            with original(*args, **kwargs) as txn:
                yield txn
                if self.armed:
                    self.armed = False
                    raise sqlite3.OperationalError("database is locked")

        store.transaction = transaction

    def execute(self, s: StageExecution) -> TaskResult:
        self.armed = True
        return TaskResult.success(outputs={"answer": 42}, context={"asked": True})


def test_a_save_that_waited_for_a_lock_keeps_its_events(stack: Stack) -> None:
    locks = Locks(stack.store)
    engine = _engine(stack, locks=locks)
    wf = engine.run([stage("only", "locks")])
    assert (wf.status, locks.armed) == (S.SUCCEEDED, False), show(wf, engine)
    kinds = (EventType.CONTEXT_UPDATED, EventType.OUTPUTS_UPDATED)
    assert [e.data["changed_keys"] for kind in kinds for e in events_of(stack, wf.id, kind)] == [["asked"], ["answer"]]
