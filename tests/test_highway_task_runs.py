from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.highway import HighwayTask
from tests.flow_engine import Engine, by_ref, show, stage


class Highway:
    """A Highway API on a local port: one run for each idempotency key, completed at its first poll."""

    def __init__(self) -> None:
        self.runs: dict[str, str] = {}
        self.faults: dict[str, list[str]] = {"POST": [], "GET": []}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self, body: dict[str, Any]) -> None:
                fault = outer.faults[self.command].pop(0) if outer.faults[self.command] else ""
                raw = json.dumps(body).encode()
                if fault == "dropped":
                    self.close_connection = True
                    return
                self.send_response(int(fault) if fault.isdigit() else 200)
                self.send_header("Content-Length", str(len(raw) + (100 if fault == "cut" else 0)))
                self.end_headers()
                self.wfile.write(raw)
                self.close_connection = fault == "cut"

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                key = self.headers["X-Idempotency-Key"]
                self._answer({"data": {"workflow_run_id": outer.runs.setdefault(key, f"run-{len(outer.runs) + 1}")}})

            def do_GET(self) -> None:
                self._answer({"data": {"state": "completed", "result": self.path.rsplit("/", 1)[1]}})

            def log_message(self, *a: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def context(self, **definition: Any) -> dict[str, Any]:
        return {
            "highway_api_endpoint": f"http://127.0.0.1:{self.server.server_port}",
            "highway_api_key": "k",
            "highway_poll_interval_seconds": 0.05,
            "highway_workflow_definition": {"name": "w", **definition},
        }


@pytest.fixture
def highway() -> Iterator[Highway]:
    api = Highway()
    yield api
    api.server.shutdown()
    api.server.server_close()


def test_a_second_pass_submits_a_second_highway_run(repository: Any, queue: Any, highway: Highway) -> None:
    results: list[Any] = []

    class Again(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            results.append(s.context.get("highway_result"))
            return TaskResult.jump_to("hw") if len(results) == 1 else TaskResult.success()

    eng = Engine(repository, queue, {"hw": HighwayTask(), "again": Again()})
    wf = eng.run([stage("hw", "hw", context=highway.context()), stage("again", "again", needs={"hw"})], idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert len(highway.runs) == 2 and results == ["run-1", "run-2"], f"{highway.runs} {results}"


def test_two_highway_stages_in_a_row_submit_two_runs(repository: Any, queue: Any, highway: Highway) -> None:
    eng = Engine(repository, queue, {"hw": HighwayTask()})
    stages = [
        stage("first", "hw", context=highway.context(step=1)),
        stage("second", "hw", {"first"}, context=highway.context(step=2)),
    ]
    wf = eng.run(stages, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    got = [by_ref(wf, ref).outputs.get("highway_result") for ref in ("first", "second")]
    assert len(highway.runs) == 2 and got == ["run-1", "run-2"], f"{highway.runs} {got}"


@pytest.mark.parametrize("fault", ["429", "408", "503", "dropped", "cut"])
@pytest.mark.parametrize("method", ["POST", "GET"])
def test_a_passing_fault_of_highway_does_not_end_the_task(highway: Highway, method: str, fault: str) -> None:
    highway.faults[method].append(fault)
    s = stage("hw", "hw", context=highway.context())
    s.tasks[0].start_time = 1
    if method == "GET":
        s.context.update(HighwayTask().execute(s).context)
        assert s.context["highway_run_id"] == "run-1"
    result = HighwayTask().execute(s)
    assert not highway.faults[method], "the fault was not served"
    assert result.status == S.RUNNING, f"{result.status.name}: {result.context}"


@pytest.mark.parametrize("method", ["POST", "GET"])
def test_a_refusal_of_highway_ends_the_task(highway: Highway, method: str) -> None:
    highway.faults[method].append("403")
    s = stage("hw", "hw", context=highway.context())
    s.tasks[0].start_time = 1
    if method == "GET":
        s.context.update(HighwayTask().execute(s).context)
    result = HighwayTask().execute(s)
    assert not highway.faults[method], "the fault was not served"
    assert result.status == S.TERMINAL, f"{result.status.name}: {result.context}"


@pytest.mark.parametrize("generation", [0, 1])
def test_the_idempotency_key_follows_the_pass(highway: Highway, generation: int) -> None:
    s = stage("hw", "hw", context=highway.context())
    s.tasks[0].start_time = 1
    s.tasks[0].status = S.RUNNING
    HighwayTask().execute(s)
    s.tasks[0].generation = generation
    HighwayTask().execute(s)
    assert len(highway.runs) == 1 + generation, f"{len(highway.runs)} runs at generation {generation}"
