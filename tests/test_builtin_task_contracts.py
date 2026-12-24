from __future__ import annotations

import gc
import multiprocessing
import os
import signal
import struct
import threading
import time
from collections.abc import Iterator
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskRegistry, TaskResult
from stabilize.errors import TransientError
from stabilize.hitl import ApprovalTask, approve
from stabilize.models.stage.definition import stage_to_definition
from stabilize.models.status import WorkflowStatus as S
from stabilize.resilience.process_executor import ProcessIsolatedTaskExecutor
from stabilize.stages.loop_builder import LoopBuilder
from stabilize.tasks.python import PythonTask
from stabilize.tasks.shell import ShellTask
from stabilize.tasks.sub_workflow import SubWorkflowTask
from tests.flow_engine import Engine, by_ref, show, stage


def test_one_approval_does_not_pass_two_gates(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {"approval": ApprovalTask()})
    wf_id = eng.start([stage("gate", ["approval", "approval"])])
    wf = eng.drive(wf_id)
    gate = by_ref(wf, "gate")
    assert gate.status == S.SUSPENDED
    approve(queue, wf_id, gate.id, {"by": "first"})
    wf = eng.drive(wf_id)
    tasks = [t.status.name for t in by_ref(wf, "gate").tasks]
    assert by_ref(wf, "gate").status == S.SUSPENDED, f"one approval passed two gates: {tasks}"
    approve(queue, wf_id, gate.id, {"by": "second"})
    assert eng.drive(wf_id).status == S.SUCCEEDED


def test_a_task_behind_a_gate_still_reads_the_approval(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {"approval": ApprovalTask(), "python": PythonTask()})
    context = {"script": "RESULT = INPUT['_signal_data']['by']"}
    wf_id = eng.start([stage("gate", ["approval", "python"], context=context)])
    eng.drive(wf_id)
    approve(queue, wf_id, by_ref(repository.retrieve(wf_id), "gate").id, {"by": "ada"})
    wf = eng.drive(wf_id, idle=4)
    assert wf.status == S.SUCCEEDED, f"{show(wf, eng)} {by_ref(wf, 'gate').context.get('exception')}"
    assert by_ref(wf, "gate").outputs["result"] == "ada"


class Out(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"answer": 42, "n": int(s.context.get("n", 0)) + 1})


def _child(stages: list[StageExecution]) -> dict[str, Any]:
    return {"application": "child", "name": "child", "stages": [stage_to_definition(s) for s in stages]}


def test_the_child_outputs_reach_the_parent(file_repository: Any, file_queue: Any) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {"sub": SubWorkflowTask(), "out": Out()})
    wf = eng.run([stage("p", "sub", context={"_sub_workflow_config": _child([stage("c", "out")])})], timeout=30, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert by_ref(wf, "p").outputs["sub_workflow_outputs"].get("answer") == 42, by_ref(wf, "p").outputs


def test_a_sub_workflow_in_a_loop_runs_more_than_ten_times(file_repository: Any, file_queue: Any) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {"sub": SubWorkflowTask(), "out": Out()})
    body = [stage("p", "sub", context={"_sub_workflow_config": _child([stage("c", "mark")])}), stage("count", "out")]
    wf = eng.run(LoopBuilder.while_loop("n < 12", body, "L", 20, {"n": 0}), timeout=90, idle=4)
    failure = by_ref(wf, "p").context.get("exception")
    assert wf.status == S.SUCCEEDED, f"the loop counted as nesting: {show(wf)} {failure}"


@pytest.mark.parametrize("levels", [2, 4])
def test_the_recursion_limit_counts_nesting(file_repository: Any, file_queue: Any, levels: int) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {"sub": SubWorkflowTask()})
    inner = stage("leaf", "mark")
    for i in range(levels):
        inner = stage(f"l{i}", "sub", context={"_sub_workflow_config": _child([inner])})
    inner.context["_max_recursion_depth"] = 3
    wf = eng.run([inner], timeout=60, idle=4)
    assert (wf.status == S.SUCCEEDED) == (levels <= 3), show(wf, eng)


CASES = {
    "plain": ("echo hi {name}", {"name": "x; touch MARK"}, "hi x; touch MARK"),
    "single_quoted": ("echo 'was: {name}'", {"name": "x; touch MARK; echo "}, "was: x; touch MARK; echo "),
    "double_quoted": ('echo "hi {name}"', {"name": "$(touch MARK)"}, "hi $(touch MARK)"),
    "double_quoted_quote": ('echo "hi {name}"', {"name": '"; touch MARK; "'}, 'hi "; touch MARK; "'),
    "second_pass": ("echo {a}", {"a": "{b}", "b": "; touch MARK;"}, "{b}"),
    "benign_single_quoted": ("echo 'v={name}'", {"name": "abc"}, "v=abc"),
    "benign_double_quoted": ('echo "v={name}"', {"name": "abc"}, "v=abc"),
    "benign_spaces_double_quoted": ('echo "v={name}"', {"name": "a b"}, "v=a b"),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_a_placeholder_value_is_data(tmp_path: Path, case: str) -> None:
    command, values, expected = CASES[case]
    mark = tmp_path / "MARK"
    s = stage("s", "x", context={"command": command, "cwd": str(tmp_path), **values})
    result = ShellTask().execute(s)
    got = (result.outputs or {}).get("stdout")
    assert not mark.exists(), f"the value ran as a command; stdout={got!r}"
    assert got == expected.strip(), f"{got!r}"


def test_python_task_keeps_undecodable_output() -> None:
    script = "import sys\nsys.stdout.buffer.write(b'\\xff\\xfe ok\\n')\nsys.stdout.flush()\nRESULT = 7"
    s = stage("s", "x", context={"script": script})
    result = PythonTask().execute(s)
    assert result.status == S.SUCCEEDED, result
    assert result.outputs["result"] == 7


@pytest.mark.parametrize("task", ["shell", "python"])
def test_a_nul_byte_in_the_output_does_not_fail_the_task(repository: Any, queue: Any, task: str) -> None:
    eng = Engine(repository, queue, {"shell": ShellTask(), "python": PythonTask()})
    context = {"shell": {"command": "printf 'a\\000b'"}, "python": {"script": "print('a\\0b')"}}[task]
    wf = eng.run([stage("s", task, context=context)], idle=4)
    assert wf.status == S.SUCCEEDED, f"{show(wf, eng)} {by_ref(wf, 's').context.get('exception')}"
    assert by_ref(wf, "s").outputs["stdout"] == "a\ufffdb"


def test_python_task_keeps_its_result_when_stdout_is_truncated() -> None:
    s = stage("s", "x", context={"script": "print('x' * 5000)\nRESULT = 7", "max_output_size": 1000})
    result = PythonTask().execute(s)
    assert result.outputs.get("result") == 7, {k: str(v)[:80] for k, v in result.outputs.items()}
    assert result.outputs["truncated"] is True


class Crash(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        os._exit(3)


class Fine(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"big": "x" * 3_000_000})


class Exits(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        raise SystemExit(4)


class Unsendable(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"lock": threading.Lock()})


class TwoArgumentsError(TransientError):
    def __init__(self, host: str, port: int) -> None:
        super().__init__(f"{host}:{port} is busy")


class Busy(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        raise TwoArgumentsError("db", 5432)


def _send_a_part() -> None:
    for held in gc.get_objects():
        if isinstance(held, Connection) and not held.closed and held.writable and not held.readable:
            os.write(held.fileno(), struct.pack("!i", 1000) + b"part")


class DiesWhileSending(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        _send_a_part()
        os._exit(9)


class FreezesWhileSending(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        _send_a_part()
        Path(s.context["sent"]).touch()
        os.kill(os.getpid(), signal.SIGSTOP)
        return TaskResult.success()


class StaysAfterItsAnswer(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        threading.Thread(target=time.sleep, args=(120,)).start()
        return TaskResult.success(outputs={"answer": 42})


@pytest.fixture()
def left_behind() -> Iterator[Any]:
    before = {process.pid for process in multiprocessing.active_children()}

    def found() -> list[Any]:
        return [process for process in multiprocessing.active_children() if process.pid not in before]

    yield found
    for process in found():
        process.kill()
        process.join(timeout=5)


@pytest.mark.timeout(60)
def test_a_worker_that_freezes_while_it_sends_is_ended_at_the_timeout(tmp_path: Path, left_behind: Any) -> None:
    sent = tmp_path / "sent"
    begin = time.monotonic()
    result = ProcessIsolatedTaskExecutor(timeout_seconds=15).execute(
        FreezesWhileSending(), stage("s", "x", context={"sent": str(sent)})
    )
    took = time.monotonic() - begin
    assert sent.exists(), f"the worker had not begun to send: {result.context}"
    assert result.status == S.TERMINAL
    assert "timed out after 15s" in str(result.context), result.context
    assert took < 40, f"ended after {took:.1f}s"
    assert left_behind() == [], "left a worker process behind"


@pytest.mark.timeout(60)
def test_a_worker_that_does_not_exit_after_its_answer_is_ended(left_behind: Any) -> None:
    result = ProcessIsolatedTaskExecutor(timeout_seconds=50).execute(StaysAfterItsAnswer(), stage("s", "x"))
    assert result.status == S.SUCCEEDED
    assert result.outputs == {"answer": 42}
    assert left_behind() == [], "left a worker process behind"


@pytest.mark.timeout(60)
def test_a_worker_that_dies_while_it_sends_is_reported_with_its_exit_code() -> None:
    result = ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(DiesWhileSending(), stage("s", "x"))
    assert result.status == S.TERMINAL
    assert "exit code 9" in str(result.context), result.context


def test_an_isolated_task_that_exits_is_reported_with_its_exit_code() -> None:
    result = ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(Exits(), stage("s", "x"))
    assert result.status == S.TERMINAL
    assert "exit code 4" in str(result.context), result.context


def test_an_isolated_result_that_cannot_be_sent_fails_at_once() -> None:
    begin = time.monotonic()
    with pytest.raises(Exception, match="pickle"):
        ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(Unsendable(), stage("s", "x"))
    assert time.monotonic() - begin < 15


def test_an_isolated_transient_error_stays_transient() -> None:
    with pytest.raises(TransientError, match="db:5432 is busy"):
        ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(Busy(), stage("s", "x"))


def test_a_crashed_worker_process_is_noticed_at_once() -> None:
    fine = ProcessIsolatedTaskExecutor(timeout_seconds=60).execute(Fine(), stage("s", "x"))
    assert fine.status == S.SUCCEEDED
    begin = time.monotonic()
    result = ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(Crash(), stage("s", "x"))
    took = time.monotonic() - begin
    assert result.status == S.TERMINAL
    assert took < 15, f"noticed after {took:.1f}s: {result.error if hasattr(result, 'error') else result.context}"


@pytest.mark.parametrize("name", ["wait", "noop", "timer", "mine"])
def test_a_registered_name_wins_over_a_builtin_alias(name: str) -> None:
    class Own(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success()

    registry = TaskRegistry()
    registry.register(name, Own)
    assert isinstance(registry.get(name), Own), type(registry.get(name)).__name__


@pytest.mark.parametrize("reducer", ["max", "min", "sum"])
def test_a_numeric_reducer_accepts_branches_without_a_value(repository: Any, queue: Any, reducer: str) -> None:
    class Nothing(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"score": None})

    eng = Engine(repository, queue, {"nothing": Nothing()})
    join = stage("j", "mark", {"a", "b"}, output_reducers={"score": reducer})
    wf = eng.run([stage("a", "nothing"), stage("b", "nothing"), join])
    assert wf.status == S.SUCCEEDED, show(wf, eng) + str(by_ref(wf, "j").context.get("exception"))


def test_an_explicit_outputs_map_of_the_child_is_kept(file_repository: Any, file_queue: Any) -> None:
    eng = Engine(file_repository, file_queue, {"sub": SubWorkflowTask(), "out": Out()})
    child = _child([stage("c", "out")])
    child["context"] = {"outputs": {"declared": "yes"}}
    wf = eng.run([stage("p", "sub", context={"_sub_workflow_config": child})], timeout=30, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    outputs = by_ref(wf, "p").outputs["sub_workflow_outputs"]
    assert outputs.get("declared") == "yes" and outputs.get("answer") == 42, outputs


@pytest.mark.parametrize("where", ["stage", "workflow"])
def test_the_nesting_depth_is_read_from_the_workflow(file_repository: Any, file_queue: Any, where: str) -> None:
    eng = Engine(file_repository, file_queue, {"sub": SubWorkflowTask()})
    depth = {"_recursion_depth": 10}
    config = {"_sub_workflow_config": _child([stage("c", "mark")])}
    context = {**config, **(depth if where == "stage" else {})}
    wf = eng.run([stage("p", "sub", context=context)], depth if where == "workflow" else {}, timeout=30, idle=4)
    assert wf.status == (S.SUCCEEDED if where == "stage" else S.TERMINAL), show(wf, eng)
