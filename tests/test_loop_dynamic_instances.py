from __future__ import annotations

import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, TaskExecution, TaskResult
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.tasks.interface import RetryableTask, Task
from tests.audit_support import make_processor, stage, start

RUNS: dict[str, int] = {}
CALLS: dict[str, int] = {}
LEFT: dict[str, int] = {}
RECEIVED: list[str] = []
RELEASED: set[str] = set()
HOLDING: set[str] = set()
JOIN = "mi_mi_join"


class Waiting(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=50)

    def held(self, stage: StageExecution) -> bool:
        CALLS[stage.ref_id] = CALLS.get(stage.ref_id, 0) + 1
        if stage.ref_id in RELEASED:
            HOLDING.discard(stage.ref_id)
            return False
        HOLDING.add(stage.ref_id)
        return True


class Hold(Waiting):
    def execute(self, stage: StageExecution) -> TaskResult:
        if self.held(stage):
            return TaskResult.running()
        RELEASED.discard(stage.ref_id)
        return TaskResult.success()


class Judge(Waiting):
    def execute(self, stage: StageExecution) -> TaskResult:
        if self.held(stage):
            return TaskResult.running()
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        if stage.context.get("replan"):
            return TaskResult.jump_to("mi")
        return TaskResult.success()


class Assess(Waiting):
    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.context.get("gated") and self.held(stage):
            return TaskResult.running()
        RELEASED.discard(stage.ref_id)
        if LEFT.get("jumps", 0) > 0:
            LEFT["jumps"] -= 1
            return TaskResult.jump_to(stage.context["target"])
        return TaskResult.success()


class Work(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success(outputs={f"result_{stage.ref_id}": RUNS[stage.ref_id]})


class Receive(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RECEIVED[:] = sorted(key for key in stage.context if key.startswith("result_"))
        return TaskResult.success()


class Entry(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


TASKS: dict[str, Any] = {
    "hold": Hold,
    "judge": Judge,
    "assess": Assess,
    "work": Work,
    "receive": Receive,
    "entry": Entry,
}


def _builder(kind: str, task: str) -> StageDefinitionBuilder:
    class Built(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return kind

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            return [TaskExecution.create(task, task, stage_start=True, stage_end=True)]

    return Built()


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    register_builder(_builder("loopwork", "work"))
    register_builder(_builder("loopjudge", "judge"))
    for state in (RUNS, CALLS, LEFT, RECEIVED, RELEASED, HOLDING):
        state.clear()


class Loop:
    def __init__(
        self,
        repository: WorkflowStore,
        queue: Queue,
        kind: str = "loopwork",
        initial: int = 0,
        source: str = "assess",
        gated: bool = False,
        **dynamic: Any,
    ) -> None:
        self.repository = repository
        self.engine = make_processor(
            repository, queue, TASKS, task_backoff_min_delay_ms=50, task_backoff_max_delay_ms=50
        )
        self.orchestrator = Orchestrator(queue, store=repository)
        self.parent = StageExecution(
            ref_id="mi",
            type="loopparent",
            name="mi",
            requisite_stage_ref_ids={"entry"},
            tasks=[TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)],
        )
        built = MultiInstanceBuilder.create_dynamic(
            parent_stage=self.parent, instance_type=kind, initial_count=initial, **dynamic
        )
        context = {"target": "entry", "gated": gated}
        if source == "assess":
            tail = [
                stage("assess", ["assess"], context=context, needs={JOIN}),
                stage("after", ["receive"], needs={"assess"}),
            ]
        elif source == "side":
            tail = [stage("side", ["assess"], context=context, needs={"mi"})]
        else:
            tail = [stage("after", ["receive"], needs={JOIN})]
        self.workflow = start(repository, queue, [stage("entry", ["entry"]), self.parent, *built, *tail])

    def until(self, ready: Callable[[], bool], timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            message = self.engine.queue.poll_one()
            if message is None:
                if ready():
                    return True
                time.sleep(0.02)
                continue
            try:
                self.engine._handle_message(message)
                self.engine.queue.ack(message)
            except Exception as error:
                message.set_error_context(error)
                self.engine.queue.reschedule(message, self.engine.config.retry_delay)
        return ready()

    def holding(self, ref: str) -> bool:
        return self.until(lambda: ref in HOLDING)

    def add(self, count: int = 1, **context: Any) -> list[str]:
        return [
            self.orchestrator.add_multi_instance(self.workflow.id, self.parent.id, dict(context)).ref_id
            for _ in range(count)
        ]

    def release(self, *refs: str) -> None:
        HOLDING.difference_update(refs)
        RELEASED.update(refs)

    def stages(self) -> dict[str, StageExecution]:
        return {s.ref_id: s for s in self.repository.retrieve(self.workflow.id).stages}

    def statuses(self, *refs: str) -> dict[str, str]:
        stages = self.stages()
        return {ref: stages[ref].status.name for ref in refs}

    def complete(self, timeout: float = 10.0) -> WorkflowStatus:
        self.until(lambda: self.repository.retrieve(self.workflow.id).status.is_complete, timeout)
        return self.repository.retrieve(self.workflow.id).status

    def passes(self, count: int, per_pass: int) -> WorkflowStatus:
        LEFT["jumps"] = count - 1
        for _ in range(count):
            assert self.holding("mi"), "the parent did not start"
            self.add(per_pass)
            self.release("mi")
        return self.complete()


def _instance_runs() -> dict[str, int]:
    return {ref: runs for ref, runs in sorted(RUNS.items()) if ref.startswith("mi_instance_")}


def test_an_instance_added_in_an_earlier_pass_of_a_loop_does_not_run_again(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue)
    status = loop.passes(3, per_pass=2)
    runs = _instance_runs()
    assert runs == {f"mi_instance_{n}": 1 for n in range(1, 7)}, (
        f"instances added in earlier passes of the loop ran again: {runs}"
    )
    assert status == WorkflowStatus.SUCCEEDED
    stages = loop.stages()
    assert {ref: s.status.name for ref, s in stages.items()} == dict.fromkeys(stages, "SUCCEEDED")
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_5", "mi_instance_6"}
    earlier = [stages[f"mi_instance_{n}"] for n in range(1, 5)]
    assert [s.requisite_stage_ref_ids for s in earlier] == [set()] * 4
    assert [s.context.get("_mi_detached") for s in earlier] == [True] * 4
    assert [s.outputs for s in earlier] == [{f"result_mi_instance_{n}": 1} for n in range(1, 5)]
    assert all(s.end_time for s in earlier)
    current = [stages["mi_instance_5"], stages["mi_instance_6"]]
    assert [s.requisite_stage_ref_ids for s in current] == [{"mi"}] * 2
    assert ["_mi_detached" in s.context for s in current] == [False] * 2
    assert stages["mi"].context["_mi_instance_count"] == 6


def test_the_stage_after_the_join_receives_the_outputs_of_the_current_pass_only(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue)
    assert loop.passes(3, per_pass=2) == WorkflowStatus.SUCCEEDED
    assert RECEIVED == ["result_mi_instance_5", "result_mi_instance_6"], (
        f"the stage after the join received outputs of earlier passes: {RECEIVED}"
    )


def test_instances_built_with_the_workflow_run_once_in_each_pass(repository: WorkflowStore, queue: Queue) -> None:
    loop = Loop(repository, queue, initial=2)
    status = loop.passes(3, per_pass=0)
    assert _instance_runs() == {"mi_instance_0": 3, "mi_instance_1": 3}
    assert RECEIVED == ["result_mi_instance_0", "result_mi_instance_1"]
    assert status == WorkflowStatus.SUCCEEDED
    stages = loop.stages()
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_0", "mi_instance_1"}
    assert ["_mi_detached" in s.context for s in stages.values()] == [False] * len(stages)


def _running_at_the_jump(loop: Loop, count: int) -> tuple[list[str], dict[str, int]]:
    LEFT["jumps"] = 1
    assert loop.holding("mi")
    first = loop.add(count)
    assert loop.holding(first[0]), "the first instance did not start"
    loop.release("mi")
    assert loop.until(lambda: LEFT["jumps"] == 0 and "mi" in HOLDING), "the jump did not restart the parent"
    return first, dict(CALLS)


def test_an_instance_running_when_the_loop_jumps_back_is_skipped_and_does_not_run_again(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue, kind="loopjudge", source="side")
    first, calls = _running_at_the_jump(loop, 1)
    later = loop.add(1)
    loop.release("mi", *later)
    status = loop.complete(timeout=6.0)
    ended = loop.stages()[first[0]]
    assert ended.status == WorkflowStatus.SKIPPED, (
        f"an instance that was running at the jump ended {ended.status.name}"
    )
    assert [task.status.name for task in ended.tasks] == ["SKIPPED"]
    assert ended.requisite_stage_ref_ids == set()
    assert ended.context.get("_mi_detached") is True
    assert CALLS[first[0]] == calls[first[0]], "its task was called again after the jump"
    assert status == WorkflowStatus.SUCCEEDED
    assert loop.stages()[JOIN].requisite_stage_ref_ids == {"mi", *later}


def test_an_instance_that_jumps_back_to_its_parent_succeeds_and_does_not_run_again(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue, kind="loopjudge", source="none")
    assert loop.holding("mi")
    jumper = loop.add(1, replan=True)[0]
    other = loop.add(1)[0]
    loop.release("mi", other)
    assert loop.until(lambda: loop.statuses("mi", other) == {"mi": "SUCCEEDED", other: "SUCCEEDED"})
    loop.release(jumper)
    assert loop.until(lambda: RUNS.get(jumper, 0) >= 1 and "mi" in HOLDING), "the jump did not restart the parent"
    third = loop.add(1)[0]
    loop.release("mi", third)
    status = loop.complete(timeout=6.0)
    runs = _instance_runs()
    assert runs == {jumper: 1, other: 1, third: 1}, f"an instance that jumped back to its parent ran again: {runs}"
    assert status == WorkflowStatus.SUCCEEDED
    stages = loop.stages()
    assert loop.statuses(jumper, other, third) == dict.fromkeys([jumper, other, third], "SUCCEEDED")
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", third}
    assert [stages[ref].context.get("_mi_detached") for ref in (jumper, other, third)] == [True, True, None]
    assert stages["mi"].context["_mi_instance_jumps"] == 1


def test_jumps_issued_by_instances_are_counted_on_the_parent_up_to_the_limit(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue, kind="loopjudge", source="none")
    jumpers: list[str] = []
    for number in range(1, 4):
        assert loop.holding("mi")
        jumper = loop.add(1, replan=True, _max_jumps=2)[0]
        jumpers.append(jumper)
        loop.release("mi")
        assert loop.until(lambda: loop.statuses("mi") == {"mi": "SUCCEEDED"})
        loop.release(jumper)
        assert loop.until(lambda ref=jumper, last=number == 3: RUNS.get(ref, 0) >= 1 and (last or "mi" in HOLDING))
    status = loop.complete(timeout=6.0)
    stages = loop.stages()
    assert loop.statuses(*jumpers) == {jumpers[0]: "SUCCEEDED", jumpers[1]: "SUCCEEDED", jumpers[2]: "TERMINAL"}, (
        "the third jump issued by an instance was not refused at a limit of 2"
    )
    assert "Max jump count exceeded: 2/2" in stages[jumpers[2]].context["jump_error"]
    assert _instance_runs() == dict.fromkeys(jumpers, 1)
    assert stages["mi"].context["_mi_instance_jumps"] == 2
    assert status == WorkflowStatus.TERMINAL


def test_an_instance_waiting_for_a_slot_when_the_loop_jumps_back_is_skipped_and_the_next_pass_gets_the_slots(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue, kind="loopjudge", source="side", max_concurrency=1)
    first, calls = _running_at_the_jump(loop, 2)
    stages = loop.stages()
    assert loop.statuses(*first) == dict.fromkeys(first, "SKIPPED")
    assert ["_concurrency_waiting_since" in stages[ref].context for ref in first] == [False, False]
    later = loop.add(2)
    loop.release("mi", *later)
    status = loop.complete(timeout=8.0)
    assert status == WorkflowStatus.SUCCEEDED
    assert loop.statuses(*later) == dict.fromkeys(later, "SUCCEEDED")
    assert CALLS[first[0]] == calls[first[0]] and first[1] not in CALLS


def test_an_instance_detached_by_hand_before_the_jump_is_left_as_it_is(
    repository: WorkflowStore, queue: Queue
) -> None:
    loop = Loop(repository, queue, gated=True)
    LEFT["jumps"] = 1
    assert loop.holding("mi")
    first = loop.add(2)
    loop.release("mi")
    assert loop.holding("assess")
    stages = loop.stages()
    for ref in first:
        stages[ref].requisite_stage_ref_ids = set()
        repository.store_stage(stages[ref])
    stages[JOIN].requisite_stage_ref_ids = {"mi"}
    repository.store_stage(stages[JOIN])
    loop.release("assess")
    assert loop.holding("mi")
    later = loop.add(2)
    loop.release("mi", "assess")
    assert loop.complete() == WorkflowStatus.SUCCEEDED
    assert _instance_runs() == dict.fromkeys([*first, *later], 1)
    stages = loop.stages()
    assert ["_mi_detached" in stages[ref].context for ref in first] == [False, False]
    assert loop.statuses(*first) == dict.fromkeys(first, "SUCCEEDED")
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", *later}
    assert RECEIVED == [f"result_{ref}" for ref in later]
