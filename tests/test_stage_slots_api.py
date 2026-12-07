from __future__ import annotations

import inspect
from typing import Any

import pytest

from stabilize import StageExecution, TaskExecution, Workflow
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.stage import SyntheticStageOwner
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests import dynamic_instance_support as dyn
from tests import stage_slots_support as slots
from tests.audit_support import drive, stage, start

KEY, LIMIT = slots.KEY, slots.LIMIT


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    dyn.reset()
    slots.reset()


def _accepts(target: Any, name: str) -> bool:
    return name in inspect.signature(target).parameters


def _parent(ref: str = "mi", **context: Any) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="holdparent",
        name=ref,
        context=dict(context),
        tasks=[TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)],
    )


def _keys(stages: list[StageExecution]) -> list[tuple[Any, Any]]:
    return [(s.context.get(KEY), s.context.get(LIMIT)) for s in stages]


def test_a_stage_declares_its_key_and_limit_as_fields_that_persist_in_its_context(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert _accepts(StageExecution, "concurrency_key"), "StageExecution has no concurrency_key"
    declared = StageExecution(ref_id="a", type="test", name="a", concurrency_key="pool", concurrency_limit=3)
    assert (declared.context[KEY], declared.context[LIMIT]) == ("pool", 3)
    loaded = StageExecution(ref_id="b", type="test", name="b", context={KEY: "pool", LIMIT: 3})
    assert (loaded.concurrency_key, loaded.concurrency_limit) == ("pool", 3)
    plain = StageExecution(ref_id="c", type="test", name="c")
    assert (plain.concurrency_key, plain.concurrency_limit) == (None, 0)
    assert KEY not in plain.context and LIMIT not in plain.context
    wf = Workflow.create(application="test", name="fields", stages=[declared, loaded, plain])
    repository.store(wf)
    stored = slots.by_ref(repository, wf.id)
    assert (stored["a"].concurrency_key, stored["a"].concurrency_limit) == ("pool", 3)
    assert (stored["c"].concurrency_key, stored["c"].concurrency_limit) == (None, 0)


def _refusal(stages: list[StageExecution], declared: str) -> str:
    try:
        Workflow.create(application="test", name="bad", stages=stages)
    except ValueError as refused:
        return str(refused)
    pytest.fail(f"Workflow.create accepted {declared}")


@pytest.mark.parametrize("limit", [0, -1, "6", 1.5, True])
def test_a_key_with_no_usable_limit_is_refused_when_the_workflow_is_built(limit: Any) -> None:
    refusal = _refusal([stage("a", ["hold"], {KEY: "pool", LIMIT: limit})], f"a concurrency key with limit {limit!r}")
    assert "concurrency_limit" in refusal and "pool" in refusal and "'a'" in refusal, refusal


def test_a_limit_without_a_key_is_refused_when_the_workflow_is_built() -> None:
    refusal = _refusal([stage("a", ["hold"], {LIMIT: 2})], "a concurrency limit without a key")
    assert "concurrency_key" in refusal and "'a'" in refusal, refusal


def test_one_key_with_two_limits_is_refused_when_the_workflow_is_built() -> None:
    stages = [stage("a", ["hold"], {KEY: "pool", LIMIT: 2}), stage("b", ["hold"], {KEY: "pool", LIMIT: 3})]
    refusal = _refusal(stages, "one concurrency key with two limits")
    assert "pool" in refusal and "'a'" in refusal and "'b'" in refusal, refusal


def test_two_keys_each_with_its_own_limit_are_accepted() -> None:
    stages = [stage("a", ["hold"], {KEY: "pool", LIMIT: 2}), stage("b", ["hold"], {KEY: "other", LIMIT: 3})]
    assert len(Workflow.create(application="test", name="ok", stages=stages).stages) == 2


def test_a_synthetic_stage_does_not_join_the_group_of_its_parent() -> None:
    parent = StageExecution(ref_id="p", type="test", name="p", context={KEY: "pool", LIMIT: 1, "region": "eu"})
    copied = dict(parent.context)
    before = StageExecution.create_synthetic(
        type="test", name="before", parent=parent, owner=SyntheticStageOwner.STAGE_BEFORE, context=copied
    )
    joined = {key: before.context.get(key) for key in (KEY, LIMIT)}
    assert joined == {KEY: None, LIMIT: None}, f"a synthetic stage joined the group of its parent: {joined}"
    assert before.context["region"] == "eu"
    assert (parent.context[KEY], parent.context[LIMIT]) == ("pool", 1)
    assert (copied[KEY], copied[LIMIT]) == ("pool", 1)
    other = StageExecution.create_synthetic(
        type="test", name="after", parent=parent, owner=SyntheticStageOwner.STAGE_AFTER, context={KEY: "db", LIMIT: 2}
    )
    assert (other.context[KEY], other.context[LIMIT]) == ("db", 2)


def test_fixed_instances_carry_the_key_of_their_parent_and_the_limit() -> None:
    assert _accepts(MultiInstanceBuilder.create_fixed, "max_concurrency"), (
        "MultiInstanceBuilder.create_fixed has no max_concurrency"
    )
    parent = _parent()
    built = MultiInstanceBuilder.create_fixed(parent_stage=parent, count=4, instance_type="work", max_concurrency=2)
    assert _keys(built[:4]) == [("mi:mi", 2)] * 4
    assert _keys(built[4:]) == [(None, None)]
    assert parent.mi_config is not None and parent.mi_config.max_concurrency == 2
    assert MultiInstanceConfig.from_dict(parent.mi_config.to_dict()).max_concurrency == 2
    assert KEY not in parent.context


def test_instances_built_without_a_limit_carry_no_key() -> None:
    assert _accepts(MultiInstanceBuilder.create_fixed, "max_concurrency"), (
        "MultiInstanceBuilder.create_fixed has no max_concurrency"
    )
    parent = _parent()
    built = MultiInstanceBuilder.create_fixed(parent_stage=parent, count=3, instance_type="work")
    assert _keys(built) == [(None, None)] * 4
    assert parent.mi_config is not None and parent.mi_config.max_concurrency == 0
    assert MultiInstanceConfig.from_dict({"count": 3}).max_concurrency == 0


def test_a_negative_limit_is_refused_by_every_builder() -> None:
    assert _accepts(MultiInstanceBuilder.create_fixed, "max_concurrency"), (
        "MultiInstanceBuilder.create_fixed has no max_concurrency"
    )
    with pytest.raises(ValueError, match="max_concurrency"):
        MultiInstanceBuilder.create_fixed(parent_stage=_parent(), count=2, instance_type="work", max_concurrency=-1)
    with pytest.raises(ValueError, match="max_concurrency"):
        MultiInstanceBuilder.create_dynamic(parent_stage=_parent(), instance_type="work", max_concurrency=-1)


def test_instances_counted_from_context_or_a_collection_carry_the_limit() -> None:
    assert _accepts(MultiInstanceBuilder.create_from_context, "max_concurrency"), (
        "MultiInstanceBuilder.create_from_context has no max_concurrency"
    )
    counted = MultiInstanceBuilder.create_from_context(
        parent_stage=_parent(n=3), count_key="n", instance_type="work", max_concurrency=2
    )
    assert _keys(counted[:3]) == [("mi:mi", 2)] * 3
    by_count = _parent(n=2)
    MultiInstanceBuilder.create_from_context(parent_stage=by_count, count_key="n", instance_type="work")
    assert by_count.mi_config is not None
    assert (by_count.mi_config.count, by_count.mi_config.count_from_context) == (2, "n")
    parent = _parent(items=["x", "y", "z"])
    collected = MultiInstanceBuilder.create_from_collection(
        parent_stage=parent, collection_key="items", instance_type="work", max_concurrency=1
    )
    assert _keys(collected[:3]) == [("mi:mi", 1)] * 3
    assert [s.context["item"] for s in collected[:3]] == ["x", "y", "z"]
    assert parent.mi_config is not None and parent.mi_config.max_concurrency == 1
    assert (parent.mi_config.count, parent.mi_config.collection_from_context) == (3, "items")


def test_fixed_instances_under_a_limit_run_that_many_at_a_time_and_the_join_follows(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert _accepts(MultiInstanceBuilder.create_fixed, "max_concurrency"), (
        "MultiInstanceBuilder.create_fixed has no max_concurrency"
    )
    parent = stage("mi", ["mark"])
    built = MultiInstanceBuilder.create_fixed(parent_stage=parent, count=4, instance_type="gated", max_concurrency=2)
    wf = start(repository, queue, [parent, *built])
    processor = dyn.processor(repository, queue)
    drive(processor, repository, wf.id, timeout=2.0, idle=0.5)
    held = slots.occupying(repository, wf.id, "mi:mi")
    assert len(held) == 2, f"instances holding a slot under max_concurrency=2: {held}"
    for ref in ("mi_instance_0", "mi_instance_1", "mi_instance_2", "mi_instance_3"):
        dyn.RELEASED.add((wf.id, ref))
    result = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    assert {s.ref_id: s.status.name for s in result.stages} == {
        "mi": "SUCCEEDED",
        "mi_instance_0": "SUCCEEDED",
        "mi_instance_1": "SUCCEEDED",
        "mi_instance_2": "SUCCEEDED",
        "mi_instance_3": "SUCCEEDED",
        "mi_mi_join": "SUCCEEDED",
    }
    assert result.status == WorkflowStatus.SUCCEEDED


def test_instances_added_while_the_parent_runs_take_slots_under_its_limit(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert _accepts(MultiInstanceBuilder.create_dynamic, "max_concurrency"), (
        "MultiInstanceBuilder.create_dynamic has no max_concurrency"
    )
    parent = dyn.held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="gated", max_concurrency=1)
    wf = start(repository, queue, [parent, *built])
    processor = dyn.processor(repository, queue)
    drive(processor, repository, wf.id, timeout=1.0, idle=0.4)
    stored = slots.by_ref(repository, wf.id)["mi"]
    for _ in range(3):
        dyn.add(queue, wf, stored)
    drive(processor, repository, wf.id, timeout=2.0, idle=0.5)
    instances = {ref: s for ref, s in slots.by_ref(repository, wf.id).items() if "_instance_" in ref}
    assert _keys(list(instances.values())) == [("mi:mi", 1)] * 3
    held = slots.occupying(repository, wf.id, "mi:mi")
    assert len(held) == 1, f"added instances holding a slot under max_concurrency=1: {held}"
    for ref in instances:
        dyn.RELEASED.add((wf.id, ref))
    dyn.RELEASED.add((wf.id, "mi"))
    result = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    assert {s.status.name for s in result.stages} == {"SUCCEEDED"}, {s.ref_id: s.status.name for s in result.stages}
    assert result.status == WorkflowStatus.SUCCEEDED
