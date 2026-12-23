from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskResult
from stabilize.models.stage import SyntheticStageOwner as Owner
from stabilize.models.status import WorkflowStatus as S
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from tests.repro.h import Engine, by_ref, show, stage, tasks


class ComboStageBuilder(StageDefinitionBuilder):
    before: list[tuple[str, str]] = []
    after: list[tuple[str, str]] = []
    failure: list[tuple[str, str]] = []

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return tasks(["mark"])

    def _add(self, stage: StageExecution, graph: Any, spec: list[tuple[str, str]], owner: Owner) -> None:
        for name, impl in spec:
            child = StageExecution.create_synthetic(type="repro", name=name, parent=stage, owner=owner)
            child.tasks = tasks([impl])
            graph.add(child)

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.before, Owner.STAGE_BEFORE)

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.after, Owner.STAGE_AFTER)

    def on_failure_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, self.failure, Owner.STAGE_AFTER)


class Fail(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("child failed")


class Wait(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.suspend()


class SoftFail(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.failed_continue("soft")


RAN: list[str] = []


class Named(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        RAN.append(s.name)
        return TaskResult.success()


@pytest.fixture
def engine(file_repository: Any, file_queue: Any) -> Engine:
    RAN.clear()
    ComboStageBuilder.before = []
    ComboStageBuilder.after = []
    ComboStageBuilder.failure = []
    register_builder(ComboStageBuilder())
    return Engine(file_repository, file_queue, {"fail": Fail(), "hold": Wait(), "named": Named(), "softfail": SoftFail()})


def _parent(context: dict[str, Any] | None = None) -> StageExecution:
    return StageExecution(ref_id="p", name="p", type="combo", context=context or {})


def _names(wf: Any) -> str:
    return " ".join(f"{s.name}={s.status.name}" for s in wf.stages)


@pytest.mark.parametrize("quick", ["named", "softfail"])
def test_c13_a_suspended_after_stage_keeps_its_parent_open(engine: Engine, quick: str) -> None:
    ComboStageBuilder.after = [("waits", "hold"), ("quick", quick)]
    wf = engine.run([_parent()])
    assert next(s for s in wf.stages if s.name == "waits").status == S.SUSPENDED, _names(wf)
    assert wf.status == S.RUNNING, _names(wf)
    assert by_ref(wf, "p").status == S.RUNNING, _names(wf)


@pytest.mark.parametrize("fails_in", ["task", "before"])
def test_c14_continue_on_failure_covers_a_failed_before_stage(engine: Engine, fails_in: str) -> None:
    ctx = {"continuePipelineOnFailure": True}
    if fails_in == "before":
        ComboStageBuilder.before = [("setup", "fail")]
        parent = _parent(ctx)
    else:
        parent = stage("p", "fail", context=ctx)
    wf = engine.run([parent, stage("next", "mark", {"p"})])
    assert by_ref(wf, "p").status == S.FAILED_CONTINUE, _names(wf)
    assert wf.status == S.SUCCEEDED and "next" in engine.mark.ran, _names(wf)


@pytest.mark.parametrize("fails_in", ["before"])
def test_c14b_on_failure_stages_run_after_a_failed_before_stage(engine: Engine, fails_in: str) -> None:
    ComboStageBuilder.before = [("setup", "fail")]
    ComboStageBuilder.failure = [("cleanup", "named")]
    wf = engine.run([_parent()])
    assert "cleanup" in RAN, _names(wf)
    assert wf.status == S.TERMINAL, _names(wf)


def test_c15_no_child_is_left_live_when_its_parent_halts(engine: Engine) -> None:
    ComboStageBuilder.before = [("waits", "hold"), ("setup", "fail")]
    wf = engine.run([_parent()])
    assert wf.status == S.TERMINAL, _names(wf)
    assert all(s.status.is_complete for s in wf.stages if s.name != "p"), _names(wf)


def test_c10_a_jump_target_that_waits_for_a_slot_still_bypasses_its_upstreams(file_repository: Any, file_queue: Any) -> None:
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


@pytest.mark.parametrize("cancel", [False, True])
def test_c12_a_cancelled_branch_does_not_stop_a_sibling_between_stages(file_repository: Any, file_queue: Any, cancel: bool) -> None:
    from stabilize.queue.messages import CancelStage

    repository, queue = file_repository, file_queue
    cancelled: list[int] = []

    class CancelOther(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            other = by_ref(repository.retrieve(s.execution.id), "w")
            assert other.status == S.SUSPENDED
            if cancel:
                queue.push(CancelStage(execution_type="PIPELINE", execution_id=s.execution.id, stage_id=other.id))
            cancelled.append(1)
            return TaskResult.success()

    eng = Engine(repository, queue, {"hold": Wait(), "cancel": CancelOther()})
    chain = [stage("a0", ["mark", "mark", "mark"]), stage("b0", "cancel", {"a0"})] + [stage(f"b{i}", "mark", {f"b{i - 1}"}) for i in range(1, 8)]
    wf = eng.run([stage("w", "hold"), *chain])
    assert cancelled, show(wf, eng)
    assert eng.mark.ran[3:] == [f"b{i}" for i in range(1, 8)], show(wf, eng)


def test_c09_recovery_does_not_run_tasks_after_a_failed_before_stage(engine: Engine) -> None:
    import threading

    from stabilize.queue.messages import CompleteStage
    from stabilize.recovery import recover_on_startup

    ComboStageBuilder.before = [("setup", "fail")]
    handler = engine.processor._handlers[CompleteStage]
    original = handler.handle
    swept: list[str] = []

    def handle(message: Any) -> None:
        target = engine.store.retrieve_stage(message.stage_id)
        if target.name == "p" and not swept:
            swept.append("sweep")

            def other_worker() -> None:
                recover_on_startup(engine.store, engine.queue)
                for _ in range(6):
                    engine.processor.process_one()

            worker = threading.Thread(target=other_worker)
            worker.start()
            worker.join(20)
        original(message)

    handler.handle = handle
    wf = engine.run([_parent()])
    assert swept
    assert "p" not in engine.mark.ran, _names(wf)
    assert wf.status == S.TERMINAL, _names(wf)


def test_c17_stage_enabled_reads_an_upstream_output(repository: Any, queue: Any) -> None:
    class Publish(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"deploy": True, "n": 3})

    eng = Engine(repository, queue, {"publish": Publish()})
    enabled = {"stageEnabled": {"type": "expression", "expression": "n > 2"}}
    disabled = {"stageEnabled": {"type": "expression", "expression": "n > 5"}}
    dotted = {"stageEnabled": {"type": "expression", "expression": "src.n > 2"}}
    wf = eng.run(
        [stage("src", "publish"), stage("on", "mark", {"src"}, enabled), stage("off", "mark", {"src"}, disabled), stage("dot", "mark", {"src"}, dotted)]
    )
    assert wf.status == S.SUCCEEDED
    assert sorted(eng.mark.ran) == ["dot", "on"], show(wf, eng)


@pytest.mark.parametrize("reducer", ["max", "min", "sum"])
def test_c30_a_numeric_reducer_accepts_branches_without_a_value(repository: Any, queue: Any, reducer: str) -> None:
    class Nothing(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"score": None})

    eng = Engine(repository, queue, {"nothing": Nothing()})
    wf = eng.run([stage("a", "nothing"), stage("b", "nothing"), stage("j", "mark", {"a", "b"}, output_reducers={"score": reducer})])
    assert wf.status == S.SUCCEEDED, show(wf, eng) + str(by_ref(wf, "j").context.get("exception"))
