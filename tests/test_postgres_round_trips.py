from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, TaskExecution, Workflow
from stabilize.persistence.pool_options import PoolOptions
from stabilize.persistence.postgres import PostgresWorkflowStore
from tests.wire import Wire


BATCHED = 3
ONE_BY_ONE = 6


def _stage(ref: str, needs: set[str]) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context={"n": ref},
        requisite_stage_ref_ids=needs,
        tasks=[
            TaskExecution.create(f"{ref}-1", "noop", stage_start=True),
            TaskExecution.create(f"{ref}-2", "noop", stage_end=True),
        ],
    )


@pytest.fixture
def traced(backend: str, request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[tuple[Any, Wire, Workflow]]:
    if backend != "postgres":
        pytest.skip("round trips are counted on PostgreSQL's wire protocol")
    wire = Wire(tmp_path / "wire.log")
    url = request.getfixturevalue("postgres_url")
    store = PostgresWorkflowStore(url, options=PoolOptions(on_borrow=wire.on_borrow))
    workflow = Workflow.create(
        application="round-trips",
        name="load",
        stages=[_stage("a", set()), _stage("b", set()), _stage("c", {"a", "b"})],
    )
    store.store(workflow)
    try:
        yield store, wire, workflow
    finally:
        store.close()
        wire.close()


def _shape(stage: Any) -> dict[str, Any]:
    return {
        "ref": stage.ref_id,
        "context": dict(stage.context),
        "tasks": [(task.id, task.name) for task in stage.tasks],
        "workflow": stage.execution.id,
        "known": sorted((s.ref_id, len(s.tasks)) for s in stage.execution.stages),
    }


def _loading(store: Any, wire: Wire, load: Any) -> tuple[Any, list[str]]:
    load()
    wire.cut()
    loaded = load()
    return loaded, wire.cut()


def test_loading_a_stage_sends_its_reads_in_one_round_trip(traced: tuple[Any, Wire, Workflow]) -> None:
    store, wire, workflow = traced
    target = next(s for s in workflow.stages if s.ref_id == "c")
    stage, trips = _loading(store, wire, lambda: store.retrieve_stage(target.id))
    assert trips, "the wire trace recorded nothing, so it cannot count"
    assert len(trips) <= BATCHED, f"loading one stage took {len(trips)} round trips: {trips}"
    assert _shape(stage) == {
        "ref": "c",
        "context": {"n": "c"},
        "tasks": [(task.id, task.name) for task in target.tasks],
        "workflow": workflow.id,
        "known": [("a", 0), ("b", 0), ("c", 2)],
    }


def test_loading_a_workflow_sends_its_reads_in_one_round_trip(traced: tuple[Any, Wire, Workflow]) -> None:
    store, wire, workflow = traced
    loaded, trips = _loading(store, wire, lambda: store.retrieve(workflow.id))
    assert trips, "the wire trace recorded nothing, so it cannot count"
    assert len(trips) <= BATCHED, f"loading one workflow took {len(trips)} round trips: {trips}"
    assert sorted((s.ref_id, [t.name for t in s.tasks]) for s in loaded.stages) == sorted(
        (s.ref_id, [t.name for t in s.tasks]) for s in workflow.stages
    )


def test_with_pipeline_mode_switched_off_the_same_loads_take_a_round_trip_per_statement(
    traced: tuple[Any, Wire, Workflow], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, wire, workflow = traced
    target = next(s for s in workflow.stages if s.ref_id == "c")
    batched, _ = _loading(store, wire, lambda: store.retrieve_stage(target.id))
    monkeypatch.setenv("STABILIZE_PG_PIPELINE", "0")
    plain, trips = _loading(store, wire, lambda: store.retrieve_stage(target.id))
    assert len(trips) == ONE_BY_ONE, f"with pipeline mode off, loading one stage took {len(trips)} round trips: {trips}"
    assert _shape(plain) == _shape(batched)


def test_a_stage_that_does_not_exist_is_still_reported_as_not_found(traced: tuple[Any, Wire, Workflow]) -> None:
    store, _, _ = traced
    with pytest.raises(ValueError, match="not found"):
        store.retrieve_stage("01ZZZZZZZZZZZZZZZZZZZZZZZZ")
