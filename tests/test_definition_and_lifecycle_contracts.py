from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import fields
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Workflow
from stabilize.launcher import WorkflowLauncher
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.stage.definition import stage_from_definition, stage_to_definition
from stabilize.validation import SchemaValidator
from tests.flow_engine import by_ref, stage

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


EXIT = """
import sys, threading, time
from stabilize.lifecycle import LifecycleManager
m = LifecycleManager(shutdown_timeout=5)
begun = threading.Event()
m.add_shutdown_callback(lambda: (begun.set(), time.sleep(1.0), print("callback ended", flush=True)))
m.install_handlers()
if sys.argv[1] == "running":
    m.request_shutdown()
    begun.wait(5)
print("leaving", flush=True)
"""


@pytest.mark.parametrize("shutdown", ["running", "not_begun"])
def test_the_exit_waits_for_a_shutdown(shutdown: str) -> None:
    out = subprocess.run([sys.executable, "-c", EXIT, shutdown], capture_output=True, text=True, timeout=40)
    assert out.stdout.split("\n") == ["leaving", "callback ended", ""], out.stdout + out.stderr[-500:]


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


def test_the_launcher_refuses_a_join_type_that_does_not_exist(repository: Any, queue: Any) -> None:
    launcher = WorkflowLauncher(repository, Orchestrator(queue, store=repository))
    with pytest.raises(ValueError, match="joinType 'XOR'.*N_OF_M"):
        launcher.parse_execution({"stages": [{"refId": "a", "type": "x", "joinType": "XOR"}]})


NOT_DECLARED = {
    "id", "status", "outputs", "parent_stage_id", "synthetic_stage_owner", "start_time", "end_time", "scheduled_time",
    "version", "stabilize_updated_at", "_execution", "tasks",
}  # fmt: skip


def test_a_stage_definition_keeps_every_declared_field() -> None:
    declared = StageExecution(
        ref_id="s", type="t", name="n", context={"k": 1}, requisite_stage_ref_ids={"a", "b"}, start_time_expiry=9,
        cleanup_on_failure=True, finalizer_names=["f"], join_type=JoinType.N_OF_M, join_threshold=1,
        split_type=SplitType.OR, split_conditions={"x": "True"}, mi_config=MultiInstanceConfig(3, max_concurrency=2),
        deferred_choice_group="g", milestone_ref_id="m", milestone_status="RUNNING", mutex_key="mk", cancel_region="r",
        output_reducers={"k": "sum"}, concurrency_key="ck", concurrency_limit=4,
    )  # fmt: skip
    names = [f.name for f in fields(StageExecution) if f.name not in NOT_DECLARED]
    unset = StageExecution(ref_id="", type="", name="")
    assert [n for n in names if getattr(declared, n) == getattr(unset, n)] == [], "a field has no value in this test"
    read = stage_from_definition(json.loads(json.dumps(stage_to_definition(declared))))
    lost = [n for n in names if getattr(read, n) != getattr(declared, n)]
    assert lost == [], f"the definition lost {lost}"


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
        ({"type": "number", "multipleOf": 0.01}, 19.99, True),
        ({"type": "number", "multipleOf": 0.01}, 19.995, False),
        ({"type": "array", "uniqueItems": True}, [{"a": 1}, {"a": 1}], False),
        ({"type": "array", "uniqueItems": True}, [{"a": 1}, {"a": 2}], True),
        ({"type": "array", "uniqueItems": True}, [1, True, "1"], True),
        ({"type": "array", "uniqueItems": True}, [1, 1.0], False),
        ({"enum": [1, "a"]}, True, False),
        ({"enum": [1, "a"]}, 1.0, True),
        ({"const": [False]}, [0], False),
        ({"const": [False]}, [False], True),
        ({"type": ["string", "null"], "enum": ["a"]}, None, False),
        ({"type": ["string", "null"], "enum": ["a", None]}, None, True),
    ],
)
def test_schema_rules_follow_json_schema(schema: dict[str, Any], value: Any, ok: bool) -> None:
    assert (SchemaValidator(schema).validate(value) == []) == ok
