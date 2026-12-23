from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.stages.loop_builder import LoopBuilder
from tests.repro.h import Engine, show, stage


class Body(Task):
    def __init__(self, cap: int = 40, publish: dict[str, Any] | None = None) -> None:
        self.runs = 0
        self.cap = cap
        self.publish = publish or {}

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if self.runs >= self.cap:
            return TaskResult.terminal("body cap reached")
        return TaskResult.success(outputs=dict(self.publish))


@pytest.mark.parametrize("alias", ["iteration_count", "loop_iteration", "iteration"])
def test_c04b_every_counter_alias_counts_passes(repository: Any, queue: Any, alias: str) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    wf = eng.run(LoopBuilder.while_loop(f"{alias} < 3", [stage("body", "body")], "L", 10))
    assert body.runs == 3, show(wf, eng)
    assert wf.status == S.SUCCEEDED


@pytest.mark.parametrize("alias", ["iteration_count", "loop_iteration"])
def test_c04c_repeat_until_counts_passes(repository: Any, queue: Any, alias: str) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    wf = eng.run(LoopBuilder.repeat_until(f"{alias} >= 2", [stage("body", "body")], "L", 10))
    assert body.runs == 3, show(wf, eng)
    assert wf.status == S.SUCCEEDED


def test_c04_an_inner_counter_loop_gets_its_budget_on_every_outer_pass(repository: Any, queue: Any) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    inner = LoopBuilder.while_loop("iteration_count < 2", [stage("body", "body")], "IN", 10)
    wf = eng.run(LoopBuilder.while_loop("iteration_count < 3", inner, "OUT", 10), timeout=60)
    assert body.runs == 6, f"runs={body.runs} {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED


def test_c04d_an_inner_repeat_until_gets_its_budget_on_every_outer_pass(repository: Any, queue: Any) -> None:
    def inner() -> list[StageExecution]:
        return LoopBuilder.repeat_until("done == True", [stage("body", "body")], "IN", 2, {"done": False})

    alone = Body()
    Engine(repository, queue, {"body": alone}).run(inner())
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    wf = eng.run(LoopBuilder.while_loop("iteration_count < 3", inner(), "OUT", 5), timeout=60)
    assert body.runs == 3 * alone.runs, f"alone={alone.runs} nested={body.runs} {show(wf, eng)}"


@pytest.mark.parametrize("kind", ["while", "repeat_until"])
def test_c63_max_iterations_bounds_the_body_runs(repository: Any, queue: Any, kind: str) -> None:
    body = Body()
    eng = Engine(repository, queue, {"body": body})
    if kind == "while":
        stages = LoopBuilder.while_loop("done == False", [stage("body", "body")], "L", 4, {"done": False})
    else:
        stages = LoopBuilder.repeat_until("done == True", [stage("body", "body")], "L", 4, {"done": False})
    wf = eng.run(stages)
    assert body.runs == 4, f"runs={body.runs} {show(wf, eng)}"


def test_c05_max_iterations_bounds_an_outer_loop_around_an_inner_one(repository: Any, queue: Any) -> None:
    body = Body(publish={"done": True})
    eng = Engine(repository, queue, {"body": body})
    inner = LoopBuilder.repeat_until("done == True", [stage("body", "body")], "IN", 5)
    wf = eng.run(LoopBuilder.while_loop("iteration_count < 3", inner, "OUT", 5), timeout=60)
    assert body.runs == 3, f"runs={body.runs} {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED
