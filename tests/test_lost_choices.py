"""A deferred choice that settles on completion, when a member failed and no other member can win it."""

from __future__ import annotations

import threading
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.deferred_choice import settle_lock
from stabilize.models.stage import SplitType, SyntheticStageOwner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, CompleteWorkflow, SkipStage
from tests.flow_engine import Engine, by_ref, show, stage
from tests.test_stopped_branches import Fails, Until

MARK = "_deferred_choice_failed"


def _member(ref: str, task: str, needs: set[str] | None = None, **context: Any) -> StageExecution:
    settings = {"deferredChoiceClaim": "on_complete", **context}
    return stage(ref, task, needs, settings, deferred_choice_group="g")


def _ended(ref: str) -> Any:
    return lambda statuses: statuses[ref].is_complete


def _engine(store: Any, queue: Any, **more: Any) -> Engine:
    after_one = Until(store, _ended("one"), TaskResult.success())
    return Engine(store, queue, {"fails": Fails(), "after-one": after_one, **more})


def _assert_failed(wf: Workflow, engine: Engine) -> None:
    one = by_ref(wf, "one")
    assert (one.status, wf.status) == (S.TERMINAL, S.TERMINAL), show(wf, engine)
    assert "meant to fail" in str(one.context), "the member lost the reason of its failure"
    assert MARK not in one.context and "_pruned" not in one.context


@pytest.mark.parametrize("skipped_by", ["its own condition", "a split"])
def test_a_skip_that_comes_after_the_failures_fails_the_choice(
    file_repository: Any, file_queue: Any, skipped_by: str
) -> None:
    engine = _engine(file_repository, file_queue)
    left_out: dict[str, Any] = {"split_type": SplitType.OR, "split_conditions": {"two": "False", "rest": "True"}}
    wf = engine.run(
        [
            stage("build", "mark"),
            _member("one", "fails"),
            stage("slow", "after-one", **(left_out if skipped_by == "a split" else {})),
            stage("rest", "mark", {"slow"}),
            _member("two", "mark", {"slow"}, stageEnabled=skipped_by == "a split"),
            stage("deploy", "mark", {"build", "one", "two"}),
        ]
    )
    _assert_failed(wf, engine)
    assert by_ref(wf, "two").status == S.SKIPPED, show(wf, engine)
    assert "deploy" not in engine.mark.ran and "two" not in engine.mark.ran, show(wf, engine)


def test_a_skipped_member_leaves_the_choice_to_a_member_that_can_still_win(
    file_repository: Any, file_queue: Any
) -> None:
    after_two = Until(file_repository, _ended("two"), TaskResult.success())
    engine = _engine(file_repository, file_queue, **{"after-two": after_two})
    wf = engine.run(
        [
            _member("one", "fails"),
            stage("slow", "after-one"),
            _member("two", "mark", {"slow"}, stageEnabled=False),
            _member("three", "after-two"),
            stage("deploy", "mark", {"one", "two", "three"}),
        ]
    )
    ends = [by_ref(wf, ref).status for ref in ("one", "two", "three")]
    assert ends == [S.SKIPPED, S.SKIPPED, S.SUCCEEDED], show(wf, engine)
    assert by_ref(wf, "one").context[MARK] is True
    assert (wf.status, engine.mark.ran) == (S.SUCCEEDED, ["deploy"]), show(wf, engine)


def test_a_member_that_waits_behind_a_stopped_branch_does_not_save_the_choice(
    file_repository: Any, file_queue: Any
) -> None:
    stops = Until(file_repository, _ended("one"), TaskResult.terminal("meant to stop"))
    engine = _engine(file_repository, file_queue, stops=stops)
    wf = engine.run(
        [
            _member("one", "fails"),
            stage("slow", "stops", context={"failPipeline": False}),
            _member("two", "mark", {"slow"}),
        ]
    )
    _assert_failed(wf, engine)
    assert [by_ref(wf, ref).status for ref in ("slow", "two")] == [S.STOPPED, S.NOT_STARTED], show(wf, engine)


def test_a_member_that_is_canceled_after_the_failures_fails_the_choice(file_repository: Any, file_queue: Any) -> None:
    never = Until(file_repository, lambda _statuses: False, TaskResult.success())
    engine = _engine(file_repository, file_queue, never=never)
    two = _member("two", "never")
    two.cancel_region = "r"
    wid = engine.start([_member("one", "fails"), two])
    for _ in range(400):
        if by_ref(file_repository.retrieve(wid), "one").status.is_complete:
            break
        engine.processor.process_one()
    file_queue.push(CancelRegion(execution_type="PIPELINE", execution_id=wid, region="r"))
    wf = engine.drive(wid, timeout=8)
    _assert_failed(wf, engine)
    assert by_ref(wf, "two").status == S.CANCELED, show(wf, engine)


class Jumps(Task):
    def __init__(self, target: str, times: int) -> None:
        self.target, self.times = target, times

    def execute(self, s: StageExecution) -> TaskResult:
        self.times -= 1
        return TaskResult.jump_to(self.target) if self.times >= 0 else TaskResult.success()


def test_a_member_that_fails_after_a_jump_passed_the_other_fails_the_choice(
    file_repository: Any, file_queue: Any
) -> None:
    last = Until(file_repository, _ended("two"), TaskResult.terminal("meant to fail"))
    engine = _engine(file_repository, file_queue, last=last, jumps=Jumps("target", 1))
    wf = engine.run(
        [
            _member("one", "last"),
            stage("source", "jumps"),
            _member("two", "mark", {"source"}),
            stage("target", "mark", {"source"}),
        ]
    )
    _assert_failed(wf, engine)
    assert by_ref(wf, "two").status == S.SKIPPED, show(wf, engine)


class FailsOnce(Task):
    def __init__(self) -> None:
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        return TaskResult.terminal("meant to fail") if self.runs == 1 else TaskResult.success()


def test_a_member_that_wins_in_the_next_pass_no_longer_counts_as_failed(file_repository: Any, file_queue: Any) -> None:
    engine = _engine(file_repository, file_queue, **{"fails-once": FailsOnce(), "jumps": Jumps("entry", 1)})
    wf = engine.run(
        [
            stage("entry", "mark"),
            _member("one", "fails-once", {"entry"}),
            _member("two", "after-one", {"entry"}),
            stage("again", "jumps", {"one", "two"}),
        ]
    )
    assert [by_ref(wf, ref).status for ref in ("one", "two")] == [S.SUCCEEDED, S.SKIPPED], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert MARK not in by_ref(wf, "one").context


def _stored(store: Any, stages: list[StageExecution]) -> Workflow:
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    wf.status = S.RUNNING
    store.store(wf)
    return store.retrieve(wf.id)


def test_a_skip_waits_for_a_member_that_is_settling(file_repository: Any, file_queue: Any) -> None:
    one, two = _member("one", "fails"), _member("two", "mark", stageEnabled=False)
    one.status = one.tasks[0].status = S.RUNNING
    wf = _stored(file_repository, [one, two])
    engine = _engine(file_repository, file_queue)
    skip = SkipStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=by_ref(wf, "two").id)
    skipping = threading.Thread(target=lambda: engine.processor._handlers[SkipStage].handle(skip))
    settling = by_ref(wf, "one")
    with file_repository.transaction(file_queue) as txn:
        txn.lock_admission(settle_lock(wf.id, "g"))
        settling.status = S.SKIPPED
        settling.context.update({"_pruned": True, MARK: True})
        txn.store_stage(settling)
        skipping.start()
        skipping.join(0.5)
        assert skipping.is_alive(), "the skip did not wait for the member that was settling"
    skipping.join(10)
    after = file_repository.retrieve(wf.id)
    assert [by_ref(after, ref).status for ref in ("one", "two")] == [S.TERMINAL, S.SKIPPED], show(after, engine)


def test_a_canceled_workflow_leaves_no_child_of_an_armed_merge_unstarted(repository: Any, queue: Any) -> None:
    merge = stage("merge", "mark")
    before = stage("before", "mark", parent_stage_id=merge.id, synthetic_stage_owner=SyntheticStageOwner.STAGE_BEFORE)
    other = stage("other", "mark")
    other.status = other.tasks[0].status = S.CANCELED
    wf = Workflow.create(application="repro", name="repro", stages=[other, merge, before])
    wf.status, wf.is_canceled = S.RUNNING, True
    repository.store(wf)
    engine = Engine(repository, queue, {})
    queue.push(CompleteWorkflow(execution_type=wf.type.value, execution_id=wf.id))
    engine.processor.process_all(timeout=5.0)
    after = repository.retrieve(wf.id)
    assert after.status == S.CANCELED, show(after, engine)
    assert {s.ref_id: s.status for s in after.stages} == dict.fromkeys(("other", "merge", "before"), S.CANCELED)
