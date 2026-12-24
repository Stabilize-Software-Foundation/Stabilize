from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.jump_to_stage import handler as jump_handler
from stabilize.handlers.jump_to_stage.traversal import get_downstream_stages
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from stabilize.stages.loop_builder import LoopBuilder
from stabilize.tasks.interface import RetryableTask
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
        if s.context.get("_signal_name"):
            return TaskResult.success()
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
    wf = eng.drive(wid, timeout=4)
    assert by_ref(wf, "holder").status == S.SUCCEEDED, f"the slot was not freed: {show(wf, eng)}"
    assert "t" in eng.mark.ran, show(wf, eng)


@pytest.mark.parametrize(("shape", "expected"), [("backward", 3), ("path", 3), ("over_a_stage", 1), ("once_each", 2)])
def test_a_jump_runs_a_multi_merge_once(repository: Any, queue: Any, shape: str, expected: int) -> None:
    merge = {"join_type": JoinType.MULTI_MERGE}
    if shape in ("backward", "path"):
        eng = Engine(repository, queue, {"jump": Jump("mm" if shape == "backward" else "a")})
        stages = [
            stage("root", "mark"),
            stage("a", "mark", {"root"}),
            stage("b", "mark", {"root"}),
            stage("mm", "mark", {"a", "b"}, **merge),
            stage("check", "jump", {"mm"}),
        ]
    elif shape == "over_a_stage":
        eng = Engine(repository, queue, {"jump": Jump("mm")})
        stages = [stage("src", "jump"), stage("x", "mark", {"src"}), stage("mm", "mark", {"src", "x"}, **merge)]
    else:
        eng = Engine(repository, queue, {"jump": Jump("nowhere", times=0)})
        stages = [stage("a", "mark"), stage("b", "mark"), stage("mm", "mark", {"a", "b"}, **merge)]
    wf = eng.run(stages)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert eng.mark.ran.count("mm") == expected, show(wf, eng)


class Polls(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)


class Triggers(Polls):
    """Records the upstream it runs for. When it waits, its first run ends only by a reset of the stage."""

    def __init__(self, waits: bool) -> None:
        self.waits = waits
        self.seen: list[str | None] = []

    def execute(self, s: StageExecution) -> TaskResult:
        if self.waits and s.tasks[0].generation == 0:
            return TaskResult.running()
        self.seen.append(s.context.get("_mm_trigger"))
        return TaskResult.success()


class Round(Task):
    def __init__(self) -> None:
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        return TaskResult.success(outputs={"round": self.runs})


@pytest.mark.parametrize(("condition", "second"), [("round == 2", "x"), ("False", None)], ids=["chosen", "left_out"])
def test_a_merge_runs_in_each_pass_of_a_loop(repository: Any, queue: Any, condition: str, second: str | None) -> None:
    jump = Jump("x")
    merge = Triggers(waits=False)
    eng = Engine(repository, queue, {"jump": jump, "round": Round(), "merge": merge})
    stages = [
        stage("outside", "mark"),
        stage("x", "round", split_type=SplitType.OR, split_conditions={"mm": condition}),
        stage("mm", "merge", {"outside", "x"}, join_type=JoinType.MULTI_MERGE),
        stage("check", "jump", {"mm", "x"}),
    ]
    wf = eng.run(stages, timeout=8)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert merge.seen == ["outside", second], show(wf, eng)


def test_a_firing_that_a_jump_interrupts_runs_again(file_repository: Any, file_queue: Any) -> None:
    jump = Jump("x")
    merge = Triggers(waits=True)

    class AfterTheMerge(Polls):
        def execute(self, s: StageExecution) -> TaskResult:
            started = by_ref(file_repository.retrieve(s.execution.id), "mm").status == S.RUNNING
            return TaskResult.success() if started or jump.ran else TaskResult.running()

    eng = Engine(file_repository, file_queue, {"jump": jump, "after": AfterTheMerge(), "merge": merge})
    stages = [
        stage("outside", "mark"),
        stage("x", "after"),
        stage("mm", "merge", {"outside", "x"}, join_type=JoinType.MULTI_MERGE),
        stage("check", "jump", {"mm", "x"}, join_type=JoinType.DISCRIMINATOR),
    ]
    wf = eng.run(stages, timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert (jump.ran, sorted(map(str, merge.seen))) == (2, ["outside", "x"]), show(wf, eng)


def test_a_jump_target_is_found_behind_a_long_chain() -> None:
    chain = [stage("s0", "mark")] + [stage(f"s{i}", "mark", {f"s{i - 1}"}) for i in range(1, 3000)]
    workflow = Workflow(application="chain", name="chain", stages=chain)
    try:
        found = len(get_downstream_stages(workflow, "s0"))
    except RecursionError:
        found = -1
    assert found == 2999, f"found {found} of 2999 stages behind the first"


def test_the_jump_history_does_not_grow_without_a_bound(repository: Any, queue: Any) -> None:
    past = [{"from_stage": "check", "to_stage": "a", "jump_number": n, "context_keys": []} for n in range(500)]
    eng = Engine(repository, queue, {"jump": Jump("a")})
    wf = eng.run([stage("a", "mark"), stage("check", "jump", {"a"}, {"_jump_history": past})])
    kept = by_ref(wf, "a").context["_jump_history"]
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert len(kept) <= 100, f"{len(kept)} entries are rewritten with the stage on every jump"
    assert kept[-1]["jump_number"] == 1 and kept[-2]["jump_number"] == 499


@pytest.mark.parametrize("kind", ["loop", "plain"])
def test_the_log_names_the_limit_that_applies(repository: Any, queue: Any, monkeypatch: Any, kind: str) -> None:
    eng = Engine(repository, queue, {"jump": Jump("a")})
    if kind == "loop":
        stages = LoopBuilder.while_loop("iteration_count < 2", [stage("a", "mark")], "L", 5)
    else:
        stages = [stage("a", "mark"), stage("check", "jump", {"a"})]
    logged: list[str] = []
    monkeypatch.setattr(jump_handler.logger, "info", lambda text, *values: logged.append(text % values))
    eng.run(stages)
    jumps = [line for line in logged if line.startswith("Jumping from stage")]
    assert jumps
    if kind == "plain":
        assert all("jump #1/10" in line for line in jumps), jumps
    else:
        assert all("max_iterations" in line and "jump #" not in line for line in jumps), jumps
