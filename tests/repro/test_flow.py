from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from tests.repro.h import Engine, by_ref, show, stage


@pytest.mark.parametrize("window", ["none", "before_claim", "after_claim"])
def test_c01_c02_a_start_stage_survives_a_concurrent_write(repository: Any, queue: Any, monkeypatch: Any, window: str) -> None:
    eng = Engine(repository, queue, {})
    hook = {"none": "", "before_claim": "get_upstream_stages", "after_claim": "get_merged_ancestor_outputs"}[window]
    fired: list[int] = []
    if hook:
        original = getattr(repository, hook)

        def interfere(execution_id: str, ref_id: str, *a: Any, **k: Any) -> Any:
            result = original(execution_id, ref_id, *a, **k)
            if ref_id == "b" and not fired:
                fired.append(1)
                current = by_ref(repository.retrieve(execution_id), "b")
                row = repository.retrieve_stage(current.id)
                row.context["note"] = "another worker"
                repository.store_stage(row)
            return result

        monkeypatch.setattr(repository, hook, interfere)
    wf = eng.run([stage("a", "mark"), stage("b", "mark", {"a"})])
    assert bool(fired) == bool(hook)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert eng.mark.ran == ["a", "b"], show(wf, eng)


@pytest.mark.parametrize("dead", ["none", "a", "b", "c"])
def test_c03_multi_merge_fires_once_per_live_branch(repository: Any, queue: Any, dead: str) -> None:
    triggers: list[Any] = []

    class Merge(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            triggers.append(s.context.get("_mm_trigger"))
            return TaskResult.success()

    eng = Engine(repository, queue, {"merge": Merge()})
    names = ["a", "b", "c"]
    wf = eng.run(
        [
            stage("root", "mark", split_type=SplitType.OR, split_conditions={n: str(n != dead) for n in names}),
            *[stage(n, "mark", {"root"}) for n in names],
            stage("mm", "merge", set(names), join_type=JoinType.MULTI_MERGE),
            stage("after", "mark", {"mm"}),
        ]
    )
    live = [n for n in names if n != dead]
    assert sorted(triggers) == live, f"{triggers} {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED, show(wf, eng)


@pytest.mark.parametrize("gate_first", [True, False])
def test_c06_milestone_runs_only_while_the_milestone_is_in_its_status(file_repository: Any, file_queue: Any, gate_first: bool) -> None:
    repository, queue = file_repository, file_queue
    seen: list[str] = []

    class Gated(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            seen.append(by_ref(repository.retrieve(s.execution.id), "ticket").status.name)
            return TaskResult.success()

    eng = Engine(repository, queue, {"gated": Gated()})
    gated = stage("gated", "gated", {"root"}, milestone_ref_id="ticket", milestone_status="RUNNING")
    chain = [stage("pre", "mark", {"root"}), stage("ticket", ["mark", "mark", "mark"], {"pre"})]
    body = [gated, *chain] if gate_first else [*chain, gated]
    wf = eng.run([stage("root", "mark"), *body])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert set(seen) <= {"RUNNING"}, f"ran while ticket was {seen}: {show(wf, eng)}"


def test_c07_a_disabled_member_does_not_decide_a_deferred_choice(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, {"stageEnabled": False}, deferred_choice_group="g"),
            stage("b", "mark", {"root"}, deferred_choice_group="g"),
            stage("after", "mark", {"a", "b"}),
        ]
    )
    assert "b" in eng.mark.ran, show(wf, eng)
    assert wf.status == S.SUCCEEDED, show(wf, eng)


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
def test_c08_a_forward_jump_does_not_strand_a_join(repository: Any, queue: Any, other_first: bool) -> None:
    eng = Engine(repository, queue, {"jump": Jump("z")})
    src = stage("src", ["mark", "mark", "mark", "jump"] if other_first else "jump", {"root"})
    other = stage("other", "mark" if other_first else ["mark", "mark", "mark", "mark"], {"root"})
    wf = eng.run([stage("root", "mark"), src, other, stage("join", "mark", {"src", "other"}), stage("z", "mark", {"join"})])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert "z" in eng.mark.ran


@pytest.mark.parametrize("shape", ["linear", "join_all_in_scope", "join_with_outside_branch", "deep_join_with_outside_branch"])
def test_c62_a_backward_jump_through_a_join_finishes(repository: Any, queue: Any, shape: str) -> None:
    jump = Jump("a")
    eng = Engine(repository, queue, {"jump": jump})
    if shape == "linear":
        stages = [stage("a", "mark"), stage("join", "mark", {"a"}), stage("check", "jump", {"join"})]
    elif shape == "join_all_in_scope":
        stages = [stage("a", "mark"), stage("x", "mark", {"a"}), stage("y", "mark", {"a"}), stage("join", "mark", {"x", "y"}), stage("check", "jump", {"join"})]
    elif shape == "join_with_outside_branch":
        stages = [stage("root", "mark"), stage("a", "mark", {"root"}), stage("b", "mark", {"root"}), stage("join", "mark", {"a", "b"}), stage("check", "jump", {"join"})]
    else:
        stages = [
            stage("root", "mark"), stage("a", "mark", {"root"}), stage("b", "mark", {"root"}),
            stage("join", "mark", {"a", "b"}), stage("mid", "mark", {"join"}), stage("check", "jump", {"mid"}), stage("end", "mark", {"check"}),
        ]
    wf = eng.run(stages)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert jump.ran == 2, show(wf, eng)
    assert eng.mark.ran.count("a") == 2 and eng.mark.ran.count("join") == 2, show(wf, eng)


@pytest.mark.parametrize("selected", [2, 1])
def test_c11_an_unreachable_n_of_m_threshold_ends_promptly(repository: Any, queue: Any, selected: int) -> None:
    eng = Engine(repository, queue, {}, max_stage_wait_retries=100000)
    names = ["a", "b", "c"]
    wf = eng.run(
        [
            stage("root", "mark", split_type=SplitType.OR, split_conditions={n: str(i < selected) for i, n in enumerate(names)}),
            *[stage(n, "mark", {"root"}) for n in names],
            stage("join", "mark", set(names), join_type=JoinType.N_OF_M, join_threshold=2),
        ],
        timeout=8.0,
    )
    assert wf.status.is_complete, show(wf, eng)
    assert ("join" in eng.mark.ran) == (selected == 2), show(wf, eng)


@pytest.mark.parametrize("join", ["AND", "DISCRIMINATOR", "N_OF_M"])
@pytest.mark.parametrize("window", ["get_upstream_stages", "get_merged_ancestor_outputs"])
def test_c02b_a_join_survives_two_upstreams_finishing_together(
    file_repository: Any, file_queue: Any, monkeypatch: Any, join: str, window: str
) -> None:
    """The second upstream completes on another worker while this worker starts the join."""
    import threading

    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {})
    original = getattr(repository, window)
    outcome: list[str] = []

    def interleave(execution_id: str, ref_id: str, *a: Any, **k: Any) -> Any:
        result = original(execution_id, ref_id, *a, **k)
        if ref_id == "join" and not outcome and threading.current_thread() is threading.main_thread():
            outcome.append("entered")

            def other_worker() -> None:
                for _ in range(300):
                    eng.processor.process_one()
                    if by_ref(repository.retrieve(execution_id), "slow").status == S.SUCCEEDED:
                        outcome.append("slow finished")
                        return

            worker = threading.Thread(target=other_worker)
            worker.start()
            worker.join(20)
        return result

    monkeypatch.setattr(repository, window, interleave)
    extra: dict[str, Any] = {"join_threshold": 1} if join == "N_OF_M" else {}
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("quick", "mark", {"root"}),
            stage("slow", ["mark"] * 4, {"root"}),
            stage("join", "mark", {"quick", "slow"}, join_type=JoinType[join], **extra),
            stage("after", "mark", {"join"}),
        ]
    )
    assert outcome[:1] == ["entered"]
    assert wf.status == S.SUCCEEDED, f"{outcome} {show(wf, eng)}"
    assert eng.mark.ran.count("join") == 1 and eng.mark.ran.count("after") == 1, show(wf, eng)
