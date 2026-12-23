from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.hitl import ApprovalTask, approve
from stabilize.models.stage.definition import stage_to_definition
from stabilize.models.status import WorkflowStatus as S
from stabilize.resilience.process_executor import ProcessIsolatedTaskExecutor
from stabilize.stages.loop_builder import LoopBuilder
from stabilize.tasks.highway import HighwayTask
from stabilize.tasks.python import PythonTask
from stabilize.tasks.shell import ShellTask
from stabilize.tasks.sub_workflow import SubWorkflowTask
from tests.repro.h import Engine, by_ref, show, stage


def test_c18_one_approval_does_not_pass_two_gates(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {"approval": ApprovalTask()})
    wf_id = eng.start([stage("gate", ["approval", "approval"])])
    wf = eng.drive(wf_id)
    gate = by_ref(wf, "gate")
    assert gate.status == S.SUSPENDED
    approve(queue, wf_id, gate.id, {"by": "first"})
    wf = eng.drive(wf_id)
    assert by_ref(wf, "gate").status == S.SUSPENDED, show(wf, eng) + str([t.status.name for t in by_ref(wf, "gate").tasks])
    approve(queue, wf_id, gate.id, {"by": "second"})
    assert eng.drive(wf_id).status == S.SUCCEEDED


class Out(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"answer": 42, "n": int(s.context.get("n", 0)) + 1})


def _child(stages: list[StageExecution]) -> dict[str, Any]:
    return {"application": "child", "name": "child", "stages": [stage_to_definition(s) for s in stages]}


def test_c26_the_child_outputs_reach_the_parent(file_repository: Any, file_queue: Any) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {"sub": SubWorkflowTask(), "out": Out()})
    wf = eng.run([stage("p", "sub", context={"_sub_workflow_config": _child([stage("c", "out")])})], timeout=30, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert by_ref(wf, "p").outputs["sub_workflow_outputs"].get("answer") == 42, by_ref(wf, "p").outputs


def test_c27_a_sub_workflow_in_a_loop_runs_more_than_ten_times(file_repository: Any, file_queue: Any) -> None:
    repository, queue = file_repository, file_queue
    eng = Engine(repository, queue, {"sub": SubWorkflowTask(), "out": Out()})
    body = [stage("p", "sub", context={"_sub_workflow_config": _child([stage("c", "mark")])}), stage("count", "out")]
    wf = eng.run(LoopBuilder.while_loop("n < 12", body, "L", 20, {"n": 0}), timeout=90, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf) + str(by_ref(wf, "p").context.get("exception")) + str(by_ref(wf, "p").context.get("_recursion_depth"))


@pytest.mark.parametrize("levels", [2, 4])
def test_c27b_the_recursion_limit_counts_nesting(file_repository: Any, file_queue: Any, levels: int) -> None:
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
    "single_quoted": ("echo 'Previous output: {name}'", {"name": "x; touch MARK; echo "}, "Previous output: x; touch MARK; echo "),
    "double_quoted": ('echo "hi {name}"', {"name": "$(touch MARK)"}, "hi $(touch MARK)"),
    "double_quoted_quote": ('echo "hi {name}"', {"name": '"; touch MARK; "'}, 'hi "; touch MARK; "'),
    "second_pass": ("echo {a}", {"a": "{b}", "b": "; touch MARK;"}, "{b}"),
    "benign_single_quoted": ("echo 'v={name}'", {"name": "abc"}, "v=abc"),
    "benign_double_quoted": ('echo "v={name}"', {"name": "abc"}, "v=abc"),
    "benign_spaces_double_quoted": ('echo "v={name}"', {"name": "a b"}, "v=a b"),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_c33_a_placeholder_value_is_data(tmp_path: Path, case: str) -> None:
    command, values, expected = CASES[case]
    mark = tmp_path / "MARK"
    s = stage("s", "x", context={"command": command, "cwd": str(tmp_path), **values})
    result = ShellTask().execute(s)
    got = (result.outputs or {}).get("stdout")
    assert not mark.exists(), f"the value ran as a command; stdout={got!r}"
    assert got == expected.strip(), f"{got!r}"


def test_c34_python_task_keeps_undecodable_output() -> None:
    s = stage("s", "x", context={"script": "import sys\nsys.stdout.buffer.write(b'\\xff\\xfe ok\\n')\nsys.stdout.flush()\nRESULT = 7"})
    result = PythonTask().execute(s)
    assert result.status == S.SUCCEEDED, result
    assert result.outputs["result"] == 7


def test_c35_python_task_keeps_its_result_when_stdout_is_truncated() -> None:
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


def test_c36_a_second_pass_submits_a_second_highway_run(repository: Any, queue: Any) -> None:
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


def test_c38_a_crashed_worker_process_is_noticed_at_once() -> None:
    fine = ProcessIsolatedTaskExecutor(timeout_seconds=60).execute(Fine(), stage("s", "x"))
    assert fine.status == S.SUCCEEDED
    begin = time.monotonic()
    result = ProcessIsolatedTaskExecutor(timeout_seconds=25).execute(Crash(), stage("s", "x"))
    took = time.monotonic() - begin
    assert result.status == S.TERMINAL
    assert took < 15, f"noticed after {took:.1f}s: {result.error if hasattr(result, 'error') else result.context}"


@pytest.mark.parametrize("message", ["plain text", "nul \x00 inside", "lone \ud800 surrogate"], ids=["plain", "nul", "surrogate"])
def test_c56_an_odd_exception_message_still_ends_the_task(repository: Any, queue: Any, message: str) -> None:
    runs: list[int] = []

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise ValueError(message)

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, ascii(f"runs={len(runs)} {show(wf, eng)}")
    assert len(runs) == 1


@pytest.mark.parametrize("code", [None, "AccessDenied", 403])
def test_c58_a_vendor_error_code_still_ends_the_task(repository: Any, queue: Any, code: Any) -> None:
    runs: list[int] = []

    class VendorError(Exception):
        error_code = code

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise VendorError("denied")

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, f"runs={len(runs)} {show(wf, eng)}"
    assert len(runs) == 1


@pytest.mark.parametrize("critical", [False, True])
def test_c60_a_stale_stage_is_reported_without_waiting(repository: Any, queue: Any, critical: bool) -> None:
    from stabilize import Workflow
    from stabilize.errors import ConcurrencyError
    from stabilize.persistence.transaction import TransactionHelper

    wf = Workflow.create(application="repro", name="x", stages=[stage("a", "mark")])
    repository.store(wf)
    stale = repository.retrieve_stage(wf.stages[0].id)
    fresh = repository.retrieve_stage(wf.stages[0].id)
    fresh.context["n"] = 1
    repository.store_stage(fresh)
    helper = TransactionHelper(repository, queue)
    begin = time.monotonic()
    with pytest.raises(ConcurrencyError):
        (helper.execute_atomic_critical if critical else helper.execute_atomic)(stage=stale, handler_name="x")
    took = time.monotonic() - begin
    assert took < 0.5, f"the conflict was reported after {took:.2f}s"


LIFECYCLE = '''
import sys, threading, time
from stabilize.lifecycle import LifecycleManager
m = LifecycleManager(shutdown_timeout=3)
done = []
m.add_shutdown_callback(lambda: (time.sleep(1.0), done.append(1)))
if sys.argv[1] == "request":
    m.request_shutdown()
else:
    m.install_handlers()
    import os, signal
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(0.2)
print("completed", m.wait_for_shutdown(timeout=6), "callback", bool(done))
'''


@pytest.mark.parametrize("how", ["request", "signal"])
def test_c42_c43_wait_for_shutdown_waits_for_a_shutdown_that_runs(how: str) -> None:
    out = subprocess.run([sys.executable, "-c", LIFECYCLE, how], capture_output=True, text=True, timeout=40)
    assert "completed True callback True" in out.stdout, out.stdout + out.stderr[-500:]
