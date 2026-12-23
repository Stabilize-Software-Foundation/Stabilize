from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest

from stabilize import Orchestrator, Task, TaskResult, Workflow
from stabilize.launcher import WorkflowLauncher
from stabilize.models.stage import JoinType
from stabilize.monitor.data import MonitorDataFetcher
from stabilize.validation import SchemaValidator
from tests.flow_engine import Engine, by_ref, stage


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
def test_wait_for_shutdown_waits_for_a_shutdown_that_runs(how: str) -> None:
    out = subprocess.run([sys.executable, "-c", LIFECYCLE, how], capture_output=True, text=True, timeout=40)
    assert "completed True callback True" in out.stdout, out.stdout + out.stderr[-500:]


def test_an_orchestration_is_validated_like_a_pipeline() -> None:
    def cyclic() -> list[Any]:
        return [stage("a", "mark", {"b"}), stage("b", "mark", {"a"})]

    with pytest.raises(Exception) as pipeline:
        Workflow.create(application="r", name="x", stages=cyclic())
    with pytest.raises(type(pipeline.value)):
        Workflow.create_orchestration(application="r", name="x", stages=cyclic())


def test_the_launcher_reads_the_join_and_split_of_a_stage(repository: Any, queue: Any) -> None:
    launcher = WorkflowLauncher(repository, Orchestrator(queue, store=repository))
    join = {"refId": "j", "type": "x", "requisiteStageRefIds": ["a", "b"]}
    join.update({"joinType": "N_OF_M", "joinThreshold": 1, "mutexKey": "m"})
    wf = launcher.parse_execution({"stages": [{"refId": "a", "type": "x"}, {"refId": "b", "type": "x"}, join]})
    j = by_ref(wf, "j")
    read = (j.join_type, j.join_threshold, j.mutex_key)
    assert read == (JoinType.N_OF_M, 1, "m"), f"the launcher read {read}"


@pytest.mark.parametrize(
    ("schema", "value", "ok"),
    [
        ({"type": ["string", "null"]}, None, True),
        ({"type": ["string", "null"]}, "x", True),
        ({"type": "string"}, None, False),
        ({"type": "number"}, True, False),
        ({"type": "number"}, 1.5, True),
        ({"type": "string", "pattern": "b+"}, "abbc", True),
        ({"type": "string", "pattern": "^b+$"}, "abbc", False),
    ],
)
def test_schema_rules_follow_json_schema(schema: dict[str, Any], value: Any, ok: bool) -> None:
    assert (SchemaValidator(schema).validate(value) == []) == ok


def test_the_monitor_shows_a_task_error(repository: Any, queue: Any) -> None:
    class Boom(Task):
        def execute(self, s: Any) -> TaskResult:
            raise ValueError("disk is full")

    eng = Engine(repository, queue, {"boom": Boom()})
    eng.run([stage("a", "boom")])
    data = MonitorDataFetcher(repository, queue).fetch(status_filter="all")
    errors = [t.error for w in data.workflows for s in w.stages for t in s.tasks]
    assert any("disk is full" in str(e) for e in errors), errors
