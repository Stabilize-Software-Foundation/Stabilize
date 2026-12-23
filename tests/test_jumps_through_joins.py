from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, by_ref, show, stage


class Jump(Task):
    def __init__(self, target: str, times: int = 1) -> None:
        self.target = target
        self.left = times
        self.ran = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.ran += 1
        if self.left > 0:
            self.left -= 1
            return TaskResult.jump_to(self.target)
        return TaskResult.success()


@pytest.mark.parametrize("other_first", [True, False])
def test_a_forward_jump_does_not_strand_a_join(repository: Any, queue: Any, other_first: bool) -> None:
    eng = Engine(repository, queue, {"jump": Jump("z")})
    src = stage("src", ["mark", "mark", "mark", "jump"] if other_first else "jump", {"root"})
    other = stage("other", "mark" if other_first else ["mark", "mark", "mark", "mark"], {"root"})
    join = stage("join", "mark", {"src", "other"})
    wf = eng.run([stage("root", "mark"), src, other, join, stage("z", "mark", {"join"})])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert "z" in eng.mark.ran


SHAPES = ["linear", "join_all_in_scope", "join_with_outside_branch", "deep_join_with_outside_branch"]


@pytest.mark.parametrize("shape", SHAPES)
def test_a_backward_jump_through_a_join_finishes(repository: Any, queue: Any, shape: str) -> None:
    jump = Jump("a")
    eng = Engine(repository, queue, {"jump": jump})
    if shape == "linear":
        stages = [stage("a", "mark"), stage("join", "mark", {"a"}), stage("check", "jump", {"join"})]
    elif shape == "join_all_in_scope":
        stages = [
            stage("a", "mark"),
            stage("x", "mark", {"a"}),
            stage("y", "mark", {"a"}),
            stage("join", "mark", {"x", "y"}),
            stage("check", "jump", {"join"}),
        ]
    elif shape == "join_with_outside_branch":
        stages = [
            stage("root", "mark"),
            stage("a", "mark", {"root"}),
            stage("b", "mark", {"root"}),
            stage("join", "mark", {"a", "b"}),
            stage("check", "jump", {"join"}),
        ]
    else:
        stages = [
            stage("root", "mark"),
            stage("a", "mark", {"root"}),
            stage("b", "mark", {"root"}),
            stage("join", "mark", {"a", "b"}),
            stage("mid", "mark", {"join"}),
            stage("check", "jump", {"mid"}),
            stage("end", "mark", {"check"}),
        ]
    wf = eng.run(stages)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert jump.ran == 2, show(wf, eng)
    assert eng.mark.ran.count("a") == 2 and eng.mark.ran.count("join") == 2, show(wf, eng)


class Wait(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.suspend()


def test_a_jump_target_that_waits_for_a_slot_still_bypasses_its_upstreams(
    file_repository: Any, file_queue: Any
) -> None:
    repository, queue = file_repository, file_queue
    jumped: list[int] = []

    class JumpOnce(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            jumped.append(1)
            return TaskResult.jump_to("t")

    eng = Engine(repository, queue, {"jump": JumpOnce(), "hold": Wait()}, stage_slot_recheck_max_seconds=0.05)
    slot = {"_concurrency_key": "k", "_concurrency_limit": 1}
    wid = eng.start(
        [
            stage("holder", "hold", context=dict(slot)),
            stage("never", "hold"),
            stage("src", ["mark", "mark", "mark", "jump"]),
            stage("t", "mark", {"src", "never"}, dict(slot)),
        ]
    )
    wf = eng.drive(wid, timeout=6)
    assert jumped and by_ref(wf, "holder").status == S.SUSPENDED, show(wf, eng)
    assert by_ref(wf, "t").status == S.NOT_STARTED, show(wf, eng)
    from stabilize.hitl import send_signal

    send_signal(queue, wid, by_ref(wf, "holder").id, "go")
    eng.drive(wid, timeout=4)
    assert "t" in eng.mark.ran, show(eng.store.retrieve(wid), eng)
