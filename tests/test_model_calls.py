from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Literal

import pytest

from stabilize import StageExecution
from stabilize.errors import TransientError
from stabilize.llm import AgentLoopTask, LLMClient, LLMTask, ToolRegistry, tool
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, show, stage

ANSWER = {"choices": [{"message": {"content": "hello"}}]}
CALL_TOOL = {"choices": [{"message": {"tool_calls": [{"id": "1", "function": {"name": "ping", "arguments": "{}"}}]}}]}


class Endpoint:
    def __init__(self) -> None:
        self.script: list[tuple[int, dict[str, str], Any]] = []
        self.times: list[float] = []
        endpoint = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                self.rfile.read(int(self.headers["Content-Length"]))
                endpoint.times.append(time.monotonic())
                code, headers, body = endpoint.script.pop(0)
                if code == 0:
                    self.close_connection = True
                    return
                data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
                self.send_response(code)
                for name, value in {**headers, "Content-Length": str(len(data))}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: Any) -> None:
                return

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = LLMClient("m", base_url=f"http://127.0.0.1:{self.server.server_port}", api_key="k", timeout=5)

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


@pytest.fixture
def endpoint() -> Iterator[Endpoint]:
    endpoint = Endpoint()
    yield endpoint
    endpoint.close()


def asked(kind: type[LLMTask], endpoint: Endpoint, **kw: Any) -> Any:
    task = kind(endpoint.client, **kw)
    return task.execute(stage("s", "llm", context={"prompt": "hi"}))


def test_a_rate_limited_call_is_made_again_after_the_named_time(
    endpoint: Endpoint, repository: Any, queue: Any
) -> None:
    endpoint.script = [(429, {"Retry-After": "1"}, "slow down"), (200, {}, ANSWER)]
    eng = Engine(repository, queue, {"llm": LLMTask(endpoint.client)})
    wf = eng.run([stage("a", "llm", context={"prompt": "hi"})], idle=4)
    assert wf.status == S.SUCCEEDED, f"one 429 ended the workflow: {show(wf, eng)}"
    assert wf.stages[0].outputs["completion"] == "hello"
    assert endpoint.times[1] - endpoint.times[0] >= 1.0


@pytest.mark.parametrize("kind", [LLMTask, AgentLoopTask])
@pytest.mark.parametrize("code", [0, 408, 429, 500, 503])
def test_an_endpoint_that_is_unavailable_is_asked_again(endpoint: Endpoint, kind: type[LLMTask], code: int) -> None:
    endpoint.script = [(code, {}, "later")]
    with pytest.raises(TransientError):
        asked(kind, endpoint)


@pytest.mark.parametrize("kind", [LLMTask, AgentLoopTask])
@pytest.mark.parametrize("answer", [(400, "bad"), (401, "no"), (404, "no model"), (200, "<html>")])
def test_a_refused_request_ends_the_task(endpoint: Endpoint, kind: type[LLMTask], answer: tuple[int, str]) -> None:
    endpoint.script = [(answer[0], {}, answer[1])]
    assert asked(kind, endpoint).status == S.TERMINAL


def test_a_client_used_by_another_task_reports_a_refused_request_as_permanent(endpoint: Endpoint) -> None:
    from stabilize.errors import is_transient
    from stabilize.llm import ChatMessage, LLMError

    endpoint.script = [(400, {}, "bad")]
    with pytest.raises(LLMError) as refused:
        endpoint.client.chat([ChatMessage("user", "hi")])
    assert not is_transient(refused.value), "a 400 counts as transient because urllib raised it"


def test_an_agent_that_has_called_a_tool_is_not_run_again(endpoint: Endpoint) -> None:
    calls: list[int] = []

    @tool
    def ping() -> str:
        calls.append(1)
        return "pong"

    endpoint.script = [(200, {}, CALL_TOOL), (503, {}, "later")]
    result = asked(AgentLoopTask, endpoint, tools=ToolRegistry().add(ping))
    assert result.status == S.TERMINAL and calls == [1]


ANNOTATIONS = {
    "list_of_str": (list[str], "array"),
    "sequence": (Sequence[int], "array"),
    "dict_of_any": (dict[str, Any], "object"),
    "mapping": (Mapping[str, int], "object"),
    "optional_int": (int | None, "integer"),
    "optional_list": (list[int] | None, "array"),
    "literal_numbers": (Literal[1, 2], "integer"),
    "plain_bool": (bool, "boolean"),
    "plain_float": (float, "number"),
    "either": (int | str, "string"),
}


@pytest.mark.parametrize("name", sorted(ANNOTATIONS))
def test_a_tool_announces_the_json_type_of_its_parameter(name: str) -> None:
    annotation, expected = ANNOTATIONS[name]

    def look_up(value: Any) -> str:
        return str(value)

    look_up.__annotations__["value"] = annotation
    named: Callable[..., Any] = look_up
    schema = ToolRegistry().add(named).schemas()[0]["function"]["parameters"]["properties"]["value"]
    assert schema["type"] == expected


def test_a_stage_without_a_prompt_ends_the_task(endpoint: Endpoint) -> None:
    empty = StageExecution(ref_id="s", type="llm", name="s", context={}, tasks=[])
    assert LLMTask(endpoint.client).execute(empty).status == S.TERMINAL
