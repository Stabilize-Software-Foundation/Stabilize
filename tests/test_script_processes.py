from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence.sqlite import SqliteWorkflowStore
from stabilize.queue.sqlite import SqliteQueue
from stabilize.stages.loop_builder import LoopBuilder
from stabilize.tasks.python import PythonTask
from tests.flow_engine import Engine, show, stage

TICKER = "import sys,time\nfor _ in range(200):\n    open(sys.argv[1], 'a').write('.')\n    time.sleep(0.05)\n"


def python(script: str, **context: Any) -> TaskResult:
    return PythonTask().execute(stage("s", "python", context={"script": script, **context}))


def test_a_timeout_also_kills_what_the_script_started(tmp_path: Path) -> None:
    ticks = tmp_path / "ticks"
    script = (
        "import subprocess, sys, time\n"
        f"subprocess.Popen([sys.executable, '-c', INPUT['ticker'], {str(ticks)!r}])\n"
        "time.sleep(60)\n"
    )
    result = python(script, timeout=3, inputs={"ticker": TICKER})
    assert result.status == S.TERMINAL and "timed out after 3s" in str(result.context), result
    time.sleep(0.3)
    after = ticks.stat().st_size
    assert after > 0, "the script's child never ran"
    time.sleep(0.6)
    assert ticks.stat().st_size == after, "the script's child still runs after the timeout"


FUTURE_IMPORTS = {
    "alone": "from __future__ import annotations\nRESULT = INPUT['n']\n",
    "behind_a_docstring": '"""Adds."""\nfrom __future__ import annotations; import os\nRESULT = INPUT["n"]\n',
    "over_several_lines": "# note\nfrom __future__ import (\n    annotations,\n    division,\n)\nRESULT = INPUT['n']\n",
}


@pytest.mark.parametrize("form", sorted(FUTURE_IMPORTS))
def test_a_script_may_begin_with_a_future_import(form: str) -> None:
    result = python(FUTURE_IMPORTS[form], n=3)
    assert result.status == S.SUCCEEDED, f"the script was refused: {result.context}"
    assert result.outputs["result"] == 3


def test_a_future_import_in_the_wrong_place_is_reported_by_python() -> None:
    result = python("x = 1\nfrom __future__ import annotations\n")
    assert result.status == S.TERMINAL and "must occur at the beginning" in str(result.context)


def test_no_sqlite_statement_treats_the_current_time_as_local(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'clock.db'}"
    store = SqliteWorkflowStore(url, create_tables=True)
    queue = SqliteQueue(url)
    queue._create_table()
    with sqlite3.connect(tmp_path / "clock.db") as connection:
        statements = [row[0] for row in connection.execute("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL")]
    connection.close()
    queue.close()
    store.close()
    assert any("datetime('now'" in sql for sql in statements)
    local = [sql.split("(")[0].strip() for sql in statements if "'utc'" in sql]
    assert not local, f"SQLite 3.40 and older shift the time by the host's offset in: {local}"


def test_a_loop_works_through_a_list_by_position(repository: Any, queue: Any) -> None:
    handled: list[Any] = []

    class ProcessItem(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            position = s.context["position"]
            handled.append(s.context["items"][position])
            return TaskResult.success(outputs={"position": position + 1})

    eng = Engine(repository, queue, {"item": ProcessItem()})
    start = {"items": ["a", "b", "c"], "position": 0, "total": 3}
    body = [stage("process", "item")]
    wf = eng.run(LoopBuilder.while_loop("position < total", body, max_iterations=6, context=start))
    assert wf.status == S.SUCCEEDED and handled == ["a", "b", "c"], f"handled={handled} {show(wf, eng)}"
