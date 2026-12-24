"""A stage that waits for a slot, or for its next firing, and cannot start, beside stages that can."""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.events import EventType
from stabilize.handlers import RestartStageHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import RestartStage, StartStage
from stabilize.recovery import recover_on_startup
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.tasks.interface import RetryableTask
from tests.event_stack import Stack, events_of, open_stack
from tests.flow_engine import Engine, by_ref, show, stage, tasks

WAITING = "_concurrency_waiting_since"
SLOT = {"_concurrency_key": "k", "_concurrency_limit": 1}


class Holds(RetryableTask):
    """Polls until it is let go."""

    def __init__(self) -> None:
        self.let_go = False

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success() if self.let_go else TaskResult.running()


class SecondRun(Holds):
    """Succeeds at once in its first run. Later it fails, or polls until the stage *live* has completed."""

    def __init__(self, store: Any, fails: bool) -> None:
        super().__init__()
        self.store, self.fails, self.runs = store, fails, 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if self.runs == 1:
            return TaskResult.success()
        if self.fails:
            return TaskResult.terminal("meant to fail")
        done = by_ref(self.store.retrieve(s.execution.id), "live").status.is_complete
        return TaskResult.success() if done else TaskResult.running()


def _handle_until(engine: Engine, wid: str, met: Any) -> Workflow:
    for _ in range(600):
        wf = engine.store.retrieve(wid)
        if met(wf):
            return wf
        if not engine.processor.process_one():
            time.sleep(0.005)
    raise AssertionError(show(engine.store.retrieve(wid), engine))


def _restart(wf: Workflow, ref: str) -> RestartStage:
    return RestartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=by_ref(wf, ref).id)


@pytest.mark.parametrize("again", ["fails", "runs"])
def test_a_free_slot_goes_to_the_next_stage_when_the_first_in_line_cannot_start(
    file_repository: Any, file_queue: Any, again: str
) -> None:
    holds, second = Holds(), SecondRun(file_repository, again == "fails")
    registered = {"holds": holds, "second": second}
    engine = Engine(file_repository, file_queue, registered, handler_retry_delay_seconds=30.0)
    wid = engine.start(
        [
            stage("holder", "holds", context=SLOT),
            stage("up", "second", context={"failPipeline": False}),
            stage("first", "mark", {"up"}, context=SLOT),
            stage("later", "mark", {"up"}),
            stage("live", "mark", {"later"}, context=SLOT),
        ]
    )
    wf = _handle_until(engine, wid, lambda wf: all(WAITING in by_ref(wf, ref).context for ref in ("first", "live")))
    file_queue.push(_restart(wf, "up"))
    comes_to = S.STOPPED if again == "fails" else S.RUNNING
    _handle_until(engine, wid, lambda wf: second.runs > 1 and by_ref(wf, "up").status == comes_to)
    holds.let_go = True
    wf = engine.drive(wid, timeout=8)
    assert by_ref(wf, "live").status == S.SUCCEEDED, show(wf, engine)
    assert by_ref(wf, "first").status == (S.NOT_STARTED if again == "fails" else S.SUCCEEDED), show(wf, engine)
    assert engine.mark.ran == ["later", "live", *(["first"] if again == "runs" else [])], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_recovery_ends_a_workflow_whose_waiting_instance_can_never_start(file_repository: Any, file_queue: Any) -> None:
    register_builder(LockedChild())
    engine = Engine(file_repository, file_queue, {})
    plan = stage("plan", "mark")
    built = MultiInstanceBuilder.create_dynamic(plan, "locked_child", initial_count=1, max_concurrency=1)
    waits, join = built
    waits.tasks = tasks(["mark"])
    wf = Workflow.create(application="repro", name="repro", stages=[plan, waits, join, stage("beside", "mark")])
    wf.status, wf.start_time = S.RUNNING, int(time.time() * 1000)
    by_ref(wf, "plan").status, by_ref(wf, "beside").status = S.CANCELED, S.SUCCEEDED
    waits.context[WAITING] = wf.start_time
    file_repository.store(wf)
    recover_on_startup(file_repository, file_queue)
    after = engine.drive(wf.id, timeout=4)
    assert after.status == S.CANCELED, show(after, engine)
    assert engine.mark.ran == [], show(after, engine)


class LockedChild(StageDefinitionBuilder):
    """Adds one before-stage with the mutex that the context names."""

    type = "locked_child"

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        if stage.context.get("child_mutex"):
            child = StageExecution(ref_id=f"{stage.ref_id}<0", type="locked_child", name="child")
            child.tasks, child.mutex_key = tasks(["named"]), stage.context["child_mutex"]
            graph.append(child)


class Named(Task):
    def __init__(self) -> None:
        self.ran: list[str] = []

    def execute(self, s: StageExecution) -> TaskResult:
        self.ran.append(s.name)
        return TaskResult.success()


@pytest.mark.parametrize("held_by", ["merge", "child"])
def test_a_merge_that_waits_for_its_next_firing_holds_no_mutex(
    file_repository: Any, file_queue: Any, held_by: str
) -> None:
    register_builder(LockedChild())
    named = Named()
    engine = Engine(file_repository, file_queue, {"named": named})
    merge = stage("merge", "named", {"a", "b"}, join_type=JoinType.MULTI_MERGE, type="locked_child")
    if held_by == "merge":
        merge.mutex_key = "ledger"
    else:
        merge.context["child_mutex"] = "ledger"
    wid = engine.start([stage("a", "named"), stage("b", "named", mutex_key="ledger"), merge])

    def is_armed_again(wf: Workflow) -> bool:
        return by_ref(wf, "merge").status == S.NOT_STARTED and named.ran.count("merge") == 1

    wf = _handle_until(engine, wid, is_armed_again)
    RestartStageHandler(file_queue, file_repository).handle(_restart(wf, "b"))
    wf = engine.drive(wid, timeout=6)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert (named.ran.count("b"), named.ran.count("merge")) == (2, 2), named.ran


@pytest.fixture
def stack(backend: str, tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[Stack]:
    with open_stack(backend, tmp_path, request) as opened:
        yield opened


def test_a_stage_that_waited_for_a_slot_is_recorded_as_started_once(stack: Stack) -> None:
    holds = Holds()
    engine = Engine(stack.store, stack.queue, {"holds": holds}, handler_retry_delay_seconds=30.0)
    wid = engine.start(
        [
            stage("holder", "holds", context=SLOT),
            stage("before", "mark"),
            stage("waits", "mark", {"before"}, context=SLOT),
        ]
    )
    wf = _handle_until(engine, wid, lambda wf: wf.status.is_complete or WAITING in by_ref(wf, "waits").context)
    assert by_ref(wf, "holder").status == S.RUNNING, show(wf, engine)
    holds.let_go = True
    wf = engine.drive(wid, timeout=8)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    waits = by_ref(wf, "waits").id
    changes = [e for e in events_of(stack, wid, EventType.STATUS_CHANGED) if e.entity_id == waits]
    assert [e.data["new_status"] for e in changes] == ["RUNNING", "SUCCEEDED"]


def _settle(engine: Engine, message: Any) -> None:
    engine.processor._handle_message(message)
    engine.processor._settle_or_ack(message)


def _start_of(engine: Engine, stage_id: str) -> Any:
    """Settle messages until the queue delivers a start message of the stage, and return that one unsettled."""
    for _ in range(600):
        message = engine.queue.poll_one()
        if isinstance(message, StartStage) and message.stage_id == stage_id:
            return message
        if message is None:
            time.sleep(0.005)
        else:
            _settle(engine, message)
    raise AssertionError("no start message was delivered")


def test_a_start_message_delivered_twice_does_not_strand_a_stage_that_waits_for_a_slot(
    file_repository: Any, file_queue: Any
) -> None:
    holds = Holds()
    engine = Engine(file_repository, file_queue, {"holds": holds})
    stages = [stage("holder", "holds", context=SLOT), stage("before", "mark")]
    wid = engine.start([*stages, stage("waits", "mark", {"before"}, context=SLOT)])
    waits = by_ref(file_repository.retrieve(wid), "waits").id
    lease, file_queue.lock_duration = file_queue.lock_duration, timedelta(milliseconds=200)
    first = _start_of(engine, waits)
    time.sleep(0.3)
    file_queue.lock_duration = lease
    again = _start_of(engine, waits)
    assert (again.message_id, again.attempts) == (first.message_id, 2)
    _settle(engine, first)
    _settle(engine, _start_of(engine, waits))
    holds.let_go = True
    _handle_until(engine, wid, lambda wf: by_ref(wf, "holder").status.is_complete)
    _settle(engine, again)
    wf = engine.drive(wid, timeout=8)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_processed_start_message_is_not_counted_as_one_that_is_still_to_come(
    file_repository: Any, file_queue: Any
) -> None:
    waits = stage("waits", "mark", context=SLOT)
    wf = Workflow.create(application="repro", name="repro", stages=[waits])
    file_repository.store(wf)
    file_queue.push(StartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=waits.id))
    message = file_queue.poll_one()
    file_queue.reschedule(message, timedelta(seconds=60))
    with file_repository.transaction(file_queue) as txn:
        assert txn.has_queued_stage_start(waits.id)
    file_repository.mark_message_processed(message.message_id, "StartStage", wf.id)
    with file_repository.transaction(file_queue) as txn:
        queued, expedited = txn.has_queued_stage_start(waits.id), txn.expedite_stage_start(waits.id)
    assert (queued, expedited) == (False, False)
