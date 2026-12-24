from __future__ import annotations

import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.http.task import HTTPTask
from tests.flow_engine import Engine, by_ref, show, stage

ANSWERS = {
    "no_charset": ("text/plain", b"caf\xc3\xa9", "caf\u00e9"),
    "quoted": ('text/plain; charset="iso-8859-1"', b"caf\xe9", "caf\u00e9"),
    "upper_case_name": ("text/plain; Charset=iso-8859-1", b"caf\xe9", "caf\u00e9"),
    "unknown": ("text/plain; charset=nope", b"caf\xc3\xa9", "caf\u00e9"),
    "not_an_encoding": ("text/plain; charset=undefined", b"caf\xc3\xa9", "caf\u00e9"),
    "nul_byte": ("text/plain", b"a\x00b", "a\ufffdb"),
}


@pytest.fixture
def address() -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            content_type, body, _ = ANSWERS[self.path[1:]]
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("answer", sorted(ANSWERS))
def test_a_response_body_becomes_text_a_store_keeps(repository: Any, queue: Any, address: str, answer: str) -> None:
    eng = Engine(repository, queue, {"http": HTTPTask()})
    context = {"url": f"{address}/{answer}", "allow_private_urls": True}
    wf = eng.run([stage("s", "http", context=context)], idle=4)
    assert wf.status == S.SUCCEEDED, f"{show(wf, eng)} {by_ref(wf, 's').context.get('exception')}"
    assert by_ref(wf, "s").outputs["body"] == ANSWERS[answer][2]
