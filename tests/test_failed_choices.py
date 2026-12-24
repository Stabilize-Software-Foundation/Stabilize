"""A deferred choice that settles on completion, when no member wins it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteStage, CompleteWorkflow, RestartStage
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage

MEMBERS = ("one", "two")


class Member(Task):
    """Fails unless its stage is in *good*."""

    def __init__(self) -> None:
        self.good: set[str] = set()

    def execute(self, s: StageExecution) -> TaskResult:
        if s.ref_id in self.good:
            return TaskResult.success(outputs={"chosen": s.ref_id})
        return TaskResult.terminal("meant to fail")


class Entry(Task):
    """Jumps to its own stage in its second run."""

    def __init__(self) -> None:
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        return TaskResult.jump_to("entry") if self.runs == 2 else TaskResult.success()


class Reads(Task):
    def __init__(self) -> None:
        self.chosen: list[Any] = []

    def execute(self, s: StageExecution) -> TaskResult:
        self.chosen.append(s.context.get("chosen"))
        return TaskResult.success()


class Choice:
    def __init__(self, store: Any, queue: Any) -> None:
        self.member, self.reads = Member(), Reads()
        self.queue = queue
        self.engine = Engine(store, queue, {"member": self.member, "entry": Entry(), "reads": self.reads})
        choice = {"context": {"deferredChoiceClaim": "on_complete"}, "deferred_choice_group": "g"}
        self.stages = [
            stage("entry", "entry"),
            *(stage(ref, "member", {"entry"}, **choice) for ref in MEMBERS),
            stage("after", "reads", set(MEMBERS)),
        ]

    def run(self) -> Workflow:
        return self.engine.run(self.stages, timeout=8)

    def fail(self) -> tuple[Workflow, str, str]:
        """Run the workflow until both members have failed: the workflow, the pruned member and the failed one."""
        wf = self.run()
        assert wf.status == S.TERMINAL, show(wf, self.engine)
        ends = {by_ref(wf, ref).status: ref for ref in MEMBERS}
        assert set(ends) == {S.SKIPPED, S.TERMINAL}, show(wf, self.engine)
        return wf, ends[S.SKIPPED], ends[S.TERMINAL]

    def restart(self, wf: Workflow, ref: str) -> Workflow:
        ids = {"execution_type": wf.type.value, "execution_id": wf.id}
        self.queue.push(RestartStage(**ids, stage_id=by_ref(wf, ref).id))
        return self.engine.drive(wf.id, timeout=8)


def test_the_failed_member_of_a_choice_nobody_won_wins_it_when_a_restart_succeeds(
    file_repository: Any, file_queue: Any
) -> None:
    choice = Choice(file_repository, file_queue)
    wf, pruned, failed = choice.fail()
    choice.member.good = {failed}
    wf = choice.restart(wf, failed)
    assert by_ref(wf, failed).status == S.SUCCEEDED, show(wf, choice.engine)
    assert by_ref(wf, pruned).status == S.SKIPPED, show(wf, choice.engine)
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [failed]), show(wf, choice.engine)


def test_the_pruned_member_of_a_choice_nobody_won_wins_it_when_a_restart_succeeds(
    file_repository: Any, file_queue: Any
) -> None:
    choice = Choice(file_repository, file_queue)
    wf, pruned, failed = choice.fail()
    choice.member.good = set(MEMBERS)
    wf = choice.restart(wf, pruned)
    assert by_ref(wf, pruned).status == S.SUCCEEDED, show(wf, choice.engine)
    assert (wf.status, by_ref(wf, failed).status) == (S.TERMINAL, S.TERMINAL), show(wf, choice.engine)
    wf = choice.restart(wf, failed)
    assert by_ref(wf, failed).status == S.SKIPPED, show(wf, choice.engine)
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [pruned]), show(wf, choice.engine)


def test_a_restarted_member_that_fails_again_fails_the_workflow_again(file_repository: Any, file_queue: Any) -> None:
    choice = Choice(file_repository, file_queue)
    wf, _pruned, failed = choice.fail()
    wf = choice.restart(wf, failed)
    assert (wf.status, by_ref(wf, failed).status) == (S.TERMINAL, S.TERMINAL), show(wf, choice.engine)
    assert choice.reads.chosen == []


def test_a_choice_nobody_won_is_decided_again_after_a_jump(file_repository: Any, file_queue: Any) -> None:
    choice = Choice(file_repository, file_queue)
    wf, _pruned, failed = choice.fail()
    choice.member.good = {failed}
    wf = choice.restart(wf, "entry")
    assert by_ref(wf, failed).status == S.SUCCEEDED, show(wf, choice.engine)
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [failed]), show(wf, choice.engine)


def test_the_claim_an_older_release_left_on_a_choice_nobody_won_does_not_decide_it(
    file_repository: Any, file_queue: Any
) -> None:
    choice = Choice(file_repository, file_queue)
    wf, _pruned, failed = choice.fail()
    with file_repository.transaction(file_queue) as txn:
        txn.acquire_claim(wf.id, "choice:g", "<failed>")
    choice.member.good = {failed}
    wf = choice.restart(wf, failed)
    assert by_ref(wf, failed).status == S.SUCCEEDED, show(wf, choice.engine)
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [failed]), show(wf, choice.engine)


@pytest.mark.parametrize("winner", MEMBERS)
def test_the_restarted_loser_of_a_choice_does_not_win_it(file_repository: Any, file_queue: Any, winner: str) -> None:
    choice = Choice(file_repository, file_queue)
    choice.member.good = {winner}
    wf = choice.run()
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [winner]), show(wf, choice.engine)
    loser = next(ref for ref in MEMBERS if ref != winner)
    choice.member.good = set(MEMBERS)
    wf = choice.restart(wf, loser)
    assert [by_ref(wf, ref).status for ref in (winner, loser)] == [S.SUCCEEDED, S.SKIPPED], show(wf, choice.engine)
    assert (wf.status, choice.reads.chosen) == (S.SUCCEEDED, [winner]), show(wf, choice.engine)


class Polls(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.running()


def _undecided() -> list[StageExecution]:
    choice = {"context": {"deferredChoiceClaim": "on_complete"}, "deferred_choice_group": "g"}
    return [*(stage(ref, "polls", **choice) for ref in MEMBERS), stage("after", "mark", set(MEMBERS))]


def test_a_canceled_workflow_with_an_undecided_choice_ends_canceled(file_repository: Any, file_queue: Any) -> None:
    engine = Engine(file_repository, file_queue, {"polls": Polls()})
    wid = engine.start(_undecided())
    for _ in range(400):
        if [by_ref(file_repository.retrieve(wid), ref).status for ref in MEMBERS] == [S.RUNNING, S.RUNNING]:
            break
        engine.processor.process_one()
    file_repository.cancel(wid, "a user", "no longer needed")
    wf = engine.drive(wid, timeout=8)
    assert [by_ref(wf, ref).status for ref in MEMBERS] == [S.CANCELED, S.CANCELED], show(wf, engine)
    assert (wf.status, engine.mark.ran) == (S.CANCELED, []), show(wf, engine)


def test_the_end_of_a_failed_workflow_is_no_failure_of_an_undecided_choice(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {})
    wf = Workflow.create(application="repro", name="repro", stages=[*_undecided(), stage("other", "mark")])
    wf.status = by_ref(wf, "other").status = S.TERMINAL
    ids = {"execution_type": wf.type.value, "execution_id": wf.id}
    for ref in MEMBERS:
        by_ref(wf, ref).status, by_ref(wf, ref).tasks[0].status = S.RUNNING, S.CANCELED
    repository.store(wf)
    for ref in MEMBERS:
        queue.push(CompleteStage(**ids, stage_id=by_ref(wf, ref).id))
    queue.push(CompleteWorkflow(**ids))
    engine.processor.process_all(timeout=5.0)
    after = repository.retrieve(wf.id)
    assert [by_ref(after, ref).status for ref in MEMBERS] == [S.CANCELED, S.CANCELED], show(after, engine)
    assert after.status == S.TERMINAL, show(after, engine)
