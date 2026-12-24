from __future__ import annotations

import threading
from typing import Any

import pytest

from stabilize import StageExecution, TaskExecution
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import StartStage
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from tests.flow_engine import Engine, by_ref, on_read, show, stage, tasks


@pytest.mark.parametrize("window", ["none", "before_claim", "after_claim"])
def test_a_start_stage_survives_a_concurrent_write(repository: Any, queue: Any, monkeypatch: Any, window: str) -> None:
    eng = Engine(repository, queue, {})
    fired: list[int] = []

    def interfere(execution_id: str, ref_id: str) -> None:
        if ref_id == "b" and not fired:
            fired.append(1)
            row = repository.retrieve_stage(by_ref(repository.retrieve(execution_id), "b").id)
            row.context["note"] = "another worker"
            repository.store_stage(row)

    if window != "none":
        on_read(monkeypatch, repository, window, interfere)
    wf = eng.run([stage("a", "mark"), stage("b", "mark", {"a"})])
    assert bool(fired) == (window != "none")
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert eng.mark.ran == ["a", "b"], show(wf, eng)


@pytest.mark.parametrize("join", ["AND", "DISCRIMINATOR", "N_OF_M"])
@pytest.mark.parametrize("window", ["before_claim", "after_claim"])
def test_a_join_survives_two_upstreams_finishing_together(
    file_repository: Any, file_queue: Any, monkeypatch: Any, join: str, window: str
) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {})
    outcome: list[str] = []

    def interleave(execution_id: str, ref_id: str) -> None:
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

    on_read(monkeypatch, repository, window, interleave)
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


def test_a_second_start_message_leaves_a_live_claim_to_its_owner(file_repository: Any, file_queue: Any) -> None:
    builds: list[str] = []
    eng = Engine(file_repository, file_queue, {})

    class SlowPlan(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "slow_plan"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            builds.append(threading.current_thread().name)
            if len(builds) == 1:
                start = StartStage(execution_type="PIPELINE", execution_id=stage.execution.id, stage_id=stage.id)
                file_queue.push(start)
                other = threading.Thread(target=lambda: [eng.processor.process_one() for _ in range(3)])
                other.start()
                other.join(20)
            return tasks(["mark"])

    register_builder(SlowPlan())
    wf = eng.run([StageExecution(ref_id="s", name="s", type="slow_plan")])
    assert len(builds) == 1, f"a stage whose claim is live was planned again: {builds}"
    assert eng.mark.ran == ["s"], show(wf, eng)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
