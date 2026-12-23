from __future__ import annotations

import time
from typing import Any

import pytest

from stabilize import StageExecution, Workflow
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, show, stage


def _shape(kind: str, n: int) -> list[StageExecution]:
    leaves = [stage(f"s{i}", "mark", {"root"}) for i in range(n)]
    if kind == "fan_out":
        return [stage("root", "mark"), *leaves]
    return [stage("root", "mark"), *leaves, stage("join", "mark", {f"s{i}" for i in range(n)})]


def _rows_per_stage(repository: Any, queue: Any, monkeypatch: Any, kind: str, n: int) -> float:
    built: list[int] = []
    eng = Engine(repository, queue, {})
    wf_id = eng.start(_shape(kind, n))
    original = StageExecution.__init__

    def counting(self: StageExecution, *args: Any, **kwargs: Any) -> None:
        built.append(1)
        original(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(StageExecution, "__init__", counting)
        for _ in range(40 * n):
            if not eng.processor.process_one():
                break
    wf = eng.drive(wf_id, timeout=60)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    return len(built) / n


@pytest.mark.parametrize("kind", ["fan_out", "join"])
def test_stage_rows_read_per_stage_do_not_grow_with_the_workflow(
    repository: Any, queue: Any, monkeypatch: Any, kind: str
) -> None:
    small = _rows_per_stage(repository, queue, monkeypatch, kind, 20)
    large = _rows_per_stage(repository, queue, monkeypatch, kind, 80)
    assert small > 1
    assert large <= 1.5 * small, f"{kind}: {small:.1f} rows a stage at 20 stages, {large:.1f} at 80"


def _read_time(repository: Any, siblings: int) -> float:
    fan = [stage(f"s{i}", "mark", {"root"}) for i in range(siblings)]
    stages = [stage("root", "mark"), *fan, stage("leaf", "mark", {"s0"})]
    for s in stages[:-1]:
        s.status = S.SUCCEEDED
        s.outputs = {f"o_{s.ref_id}": "x" * 20_000}
    wf = Workflow.create(application="cost", name="cost", stages=stages)
    repository.store(wf)
    best = float("inf")
    for _ in range(7):
        begin = time.perf_counter()
        merged = repository.get_merged_ancestor_outputs(wf.id, "leaf")
        best = min(best, time.perf_counter() - begin)
        assert set(merged) == {"o_root", "o_s0"}
    return best


def test_reading_ancestor_outputs_does_not_grow_with_siblings(repository: Any) -> None:
    alone = _read_time(repository, 1)
    crowded = _read_time(repository, 300)
    assert crowded <= 5 * alone + 0.002, f"{alone * 1000:.2f} ms with 1 sibling, {crowded * 1000:.2f} ms with 300"


def test_joining_two_long_lists_compares_each_item_a_few_times() -> None:
    from stabilize.dag.merge import merge_ancestor_outputs

    compared = [0]

    class Item(int):
        def __eq__(self, other: object) -> bool:
            compared[0] += 1
            return int.__eq__(self, other) is True

        def __hash__(self) -> int:
            return int.__hash__(self)

    n = 400
    outputs = {"a": {"rows": [Item(i) for i in range(n)]}, "b": {"rows": [Item(i) for i in range(n + 1)]}}
    merged = merge_ancestor_outputs(["a", "b"], outputs, {"a": set(), "b": {"a"}})
    assert merged["rows"] == list(range(n + 1))
    assert compared[0] <= 6 * n, f"{compared[0]} comparisons for two lists of {n} items"


def test_joined_lists_keep_order_and_equal_items_once() -> None:
    from stabilize.dag.merge import merge_ancestor_outputs

    first = [{"id": 1, "tags": ["x"]}, 2, None, [1, [2]]]
    second = [{"tags": ["x"], "id": 1.0}, 2.0, "2", [1, [2]], {"id": 1}, "2", {1, 2}, {2, 1}]
    outputs = {"a": {"rows": list(first)}, "b": {"rows": list(second)}}
    merged = merge_ancestor_outputs(["a", "b"], outputs, {"a": set(), "b": {"a"}})
    assert merged["rows"] == [*first, "2", {"id": 1}, {1, 2}]
    assert outputs["a"]["rows"] == first and outputs["b"]["rows"] == second
