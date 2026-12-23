from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskRegistry, TaskResult
from stabilize.hitl import ApprovalTask, approve
from stabilize.models.stage.definition import stage_to_definition
from stabilize.models.status import WorkflowStatus as S
from stabilize.resilience.process_executor import ProcessIsolatedTaskExecutor
from stabilize.stages.loop_builder import LoopBuilder
from stabilize.tasks.highway import HighwayTask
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


def test_python_task_keeps_its_result_when_stdout_is_truncated() -> None:
    s = stage("s", "x", context={"script": "print('x' * 5000)\nRESULT = 7", "max_output_size": 1000})
    result = PythonTask().execute(s)
    assert result.outputs.get("result") == 7, {k: str(v)[:80] for k, v in result.outputs.items()}
    assert result.outputs["truncated"] is True


class _Highway:
    def __init__(self) -> None:
        self.runs: dict[str, str] = {}
        outer = self

        class H(BaseHTTPRequestHandler):
            def _send(self, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                key = self.headers["X-Idempotency-Key"]
                run = outer.runs.setdefault(key, f"run-{len(outer.runs) + 1}")
                self._send({"data": {"workflow_run_id": run}})

            def do_GET(self) -> None:
                run = self.path.rsplit("/", 1)[1]
                self._send({"data": {"state": "completed", "result": run}})

            def log_message(self, *a: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"


def test_a_second_pass_submits_a_second_highway_run(repository: Any, queue: Any) -> None:
    results: list[Any] = []

    class Again(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            results.append(s.context.get("highway_result"))
            return TaskResult.jump_to("hw") if len(results) == 1 else TaskResult.success()

    highway = _Highway()
    try:
        eng = Engine(repository, queue, {"hw": HighwayTask(), "again": Again()})
        ctx = {
            "highway_api_endpoint": highway.url, "highway_api_key": "k", "highway_poll_interval_seconds": 0.05,
            "highway_workflow_definition": {"name": "w"},
        }
        wf = eng.run([stage("hw", "hw", context=ctx), stage("again", "again", {"hw"})], idle=4)
        assert wf.status == S.SUCCEEDED, show(wf, eng)
        assert len(highway.runs) == 2 and results == ["run-1", "run-2"], f"{highway.runs} {results}"
    finally:
        highway.server.shutdown()
        highway.server.server_close()


class Crash(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        os._exit(3)


class Fine(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"big": "x" * 3_000_000})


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


@pytest.mark.parametrize("generation", [0, 1])
def test_a_highway_key_changes_with_the_generation_only(generation: int) -> None:
    highway = _Highway()
    context = {
        "highway_api_endpoint": highway.url,
        "highway_api_key": "k",
        "highway_workflow_definition": {"name": "w"},
    }
    try:
        s = stage("hw", "hw", context=context)
        s.tasks[0].start_time = 1
        s.tasks[0].status = S.RUNNING
        HighwayTask().execute(s)
        s.tasks[0].generation = generation
        HighwayTask().execute(s)
        assert len(highway.runs) == 1 + generation, f"{len(highway.runs)} runs at generation {generation}"
    finally:
        highway.server.shutdown()
        highway.server.server_close()
