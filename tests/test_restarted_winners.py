"""The winner of a deferred choice is restarted: it keeps its win until that run ends without completing."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, RestartStage, SkipStage, StartStage
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage
from tests.test_stopped_branches import Until, _ids, _run_until


def _member(ref: str, task: str, claim: str, needs: set[str], **more: Any) -> StageExecution:
    context = {"deferredChoiceClaim": claim, **more}
    return stage(ref, task, needs, context, deferred_choice_group="g", cancel_region=ref)


def _restart(engine: Engine, wf: Workflow, ref: str) -> None:
    engine.queue.push(RestartStage(**_ids(wf.id), stage_id=by_ref(wf, ref).id))


@pytest.mark.parametrize("claim", ["on_start", "on_complete"])
def test_a_sibling_that_still_runs_does_not_take_the_win_of_a_restarted_member(
    file_repository: Any, file_queue: Any, monkeypatch: Any, claim: str
) -> None:
    restarted: list[bool] = []
    offered: list[bool] = []
    waits = Until(file_repository, lambda s: bool(restarted) and s["one"] == S.NOT_STARTED, TaskResult.success())
    engine = Engine(file_repository, file_queue, {"waits": waits})
    early, late = ("waits", "mark") if claim == "on_start" else ("mark", "waits")
    wid = engine.start(
        [
            stage("slow", early),
            _member("one", "mark", claim, set()),
            _member("two", late, claim, {"slow"}),
            stage("behind-one", "mark", {"one"}),
            stage("behind-two", "mark", {"two"}),
        ]
    )

    def hold(kind: Any, ref: str, held: Callable[[S], bool]) -> None:
        handler = engine.processor._handlers[kind]
        handle = handler.handle

        def deliver(message: Any) -> None:
            wf = file_repository.retrieve(wid)
            two = by_ref(wf, "two")
            if message.stage_id != by_ref(wf, ref).id or two.status.is_complete or not held(two.status):
                handle(message)
                if kind is StartStage and message.stage_id == two.id:
                    offered.append(True)
                return
            more = {"pruned": message.pruned} if kind is SkipStage else {}
            file_queue.push(kind(**_ids(wid), stage_id=message.stage_id, **more), timedelta(milliseconds=20))

        monkeypatch.setattr(handler, "handle", deliver)

    hold(SkipStage, "two", lambda status: not offered or status == S.RUNNING)
    hold(StartStage, "one", lambda _status: bool(restarted))
    _run_until(engine, wid, "behind-one", S.SUCCEEDED)
    _restart(engine, file_repository.retrieve(wid), "one")
    restarted.append(True)
    wf = engine.drive(wid, timeout=8)
    assert [by_ref(wf, ref).status for ref in ("one", "two")] == [S.SUCCEEDED, S.SKIPPED], show(wf, engine)
    assert wf.status == S.SUCCEEDED and "behind-two" not in engine.mark.ran, show(wf, engine)


class Changes(RetryableTask):
    """Returns *first* once and *later* from then on."""

    def __init__(self, first: TaskResult, later: TaskResult) -> None:
        self.next, self.later = first, later

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        result, self.next = self.next, self.later
        return result


SECOND_RUN = {
    "fails": (TaskResult.terminal("meant to fail"), S.TERMINAL),
    "is-skipped": (TaskResult.success(), S.SKIPPED),
    "is-canceled": (TaskResult.running(), S.CANCELED),
}


@pytest.mark.parametrize(
    ("claim", "second"),
    [
        ("on_complete", "fails"),
        ("on_complete", "is-skipped"),
        ("on_start", "is-skipped"),
        ("on_complete", "is-canceled"),
    ],
)
def test_a_restarted_winner_that_does_not_complete_leaves_the_choice_open(
    file_repository: Any, file_queue: Any, claim: str, second: str
) -> None:
    result, ends = SECOND_RUN[second]
    entry = Changes(TaskResult.success(outputs={"go": True}), TaskResult.success(outputs={"go": False}))
    after_one = Until(file_repository, lambda statuses: statuses["one"].is_complete, TaskResult.success())
    changes = Changes(TaskResult.success(), result)
    engine = Engine(file_repository, file_queue, {"entry": entry, "changes": changes, "after-one": after_one})
    enabled = {"stageEnabled": {"type": "expression", "expression": "entry.go"}} if second == "is-skipped" else {}
    one = _member("one", "changes", claim, {"entry"}, **enabled)
    slow = stage("slow", "after-one", {"entry"})
    wf = engine.run([stage("entry", "entry"), one, slow, _member("two", "mark", claim, {"slow"})], timeout=8)
    assert [by_ref(wf, ref).status for ref in ("one", "two")] == [S.SUCCEEDED, S.SKIPPED], show(wf, engine)
    if enabled:
        _restart(engine, wf, "entry")
        wf = engine.drive(wf.id, timeout=8)
    _restart(engine, wf, "one")
    if second == "is-canceled":
        _run_until(engine, wf.id, "one", S.RUNNING)
        file_queue.push(CancelRegion(**_ids(wf.id), region="one"))
    wf = engine.drive(wf.id, timeout=8)
    assert [by_ref(wf, ref).status for ref in ("one", "two")] == [ends, S.SKIPPED], show(wf, engine)
    _restart(engine, wf, "two")
    wf = engine.drive(wf.id, timeout=8)
    assert [by_ref(wf, ref).status for ref in ("one", "two")] == [ends, S.SUCCEEDED], show(wf, engine)
