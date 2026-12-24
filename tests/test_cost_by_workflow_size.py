from __future__ import annotations

import tracemalloc
from collections import Counter
from typing import Any

import pytest

from stabilize import StageExecution, Workflow
from stabilize.dag.merge import merge_ancestor_outputs
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence.sqlite import SqliteWorkflowStore
from stabilize.queue.messages import StartStage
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


def test_a_join_reads_its_upstream_stages_once(repository: Any, queue: Any, monkeypatch: Any) -> None:
    eng = Engine(repository, queue, {})
    handler = eng.processor._handlers[StartStage]
    handle, build = handler.handle, StageExecution.__init__
    read: list[Counter[str]] = []

    def counting(self: StageExecution, *args: Any, **kwargs: Any) -> None:
        build(self, *args, **kwargs)
        read[-1][self.ref_id] += 1

    def handle_and_count(message: Any) -> None:
        read.append(Counter())
        with monkeypatch.context() as patch:
            patch.setattr(StageExecution, "__init__", counting)
            handle(message)

    monkeypatch.setattr(handler, "handle", handle_and_count)
    wf = eng.run([stage("a", "mark"), stage("b", "mark"), stage("join", "mark", {"a", "b"})])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    of_join = [dict(r) for r in read if r["join"]]
    assert {"join": 1, "a": 1, "b": 1} in of_join
    assert all(count == 1 for r in of_join for count in r.values()), of_join


@pytest.mark.parametrize("stages", [1, 30])
def test_a_workflow_is_loaded_from_sqlite_with_three_statements(tmp_path: Any, stages: int) -> None:
    repository = SqliteWorkflowStore(f"sqlite:///{tmp_path}/load.db", create_tables=True)
    body = [stage(f"s{i}", ["mark", "mark"]) for i in range(stages)]
    wf = Workflow.create(application="cost", name="cost", stages=body)
    repository.store(wf)
    issued: list[str] = []
    connection = repository._get_connection()
    connection.set_trace_callback(issued.append)
    try:
        read = repository.retrieve(wf.id)
    finally:
        connection.set_trace_callback(None)
    assert sum(len(s.tasks) for s in read.stages) == 2 * stages
    assert len(issued) == 3, issued
    repository.close()


def _hashes_to_merge(layers: int, writers: list[str]) -> int:
    hashed = [0]

    class Ref(str):
        __slots__ = ()

        def __hash__(self) -> int:
            hashed[0] += 1
            return str.__hash__(self)

    def ref(layer: int, place: int) -> Ref:
        return Ref(f"s{layer:02d}_{place}")

    order = [ref(layer, place) for layer in range(layers) for place in range(4)]
    above = {r: {ref(int(r[1:3]) - 1, place) for place in range(4)} if r[1:3] != "00" else set() for r in order}
    outputs = {r: {f"k{i}": str(r) for i in range(20)} for r in order if str(r) in writers}
    hashed[0] = 0
    merged = merge_ancestor_outputs(order, outputs, above)
    assert merged["k0"] == writers[-1]
    return hashed[0]


def test_checking_whether_two_ancestors_are_ordered_does_not_visit_the_stages_behind_them() -> None:
    near = _hashes_to_merge(5, ["s00_0", "s00_1"]) - _hashes_to_merge(5, ["s00_1"])
    far = _hashes_to_merge(40, ["s00_0", "s00_1"]) - _hashes_to_merge(40, ["s00_1"])
    assert near > 0
    assert far <= 2 * near, f"{near} lookups with 5 layers of ancestors and {far} with 40"


def _bytes_read(repository: Any, siblings: int) -> int:
    fan = [stage(f"s{i}", "mark", {"root"}) for i in range(siblings)]
    stages = [stage("root", "mark"), *fan, stage("leaf", "mark", {"s0"})]
    for s in stages[:-1]:
        s.status = S.SUCCEEDED
        s.outputs = {f"o_{s.ref_id}": "x" * 20_000}
    wf = Workflow.create(application="cost", name="cost", stages=stages)
    repository.store(wf)
    assert set(repository.get_merged_ancestor_outputs(wf.id, "leaf")) == {"o_root", "o_s0"}
    tracemalloc.start()
    try:
        repository.get_merged_ancestor_outputs(wf.id, "leaf")
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def test_reading_ancestor_outputs_does_not_grow_with_siblings(repository: Any) -> None:
    alone = _bytes_read(repository, 1)
    crowded = _bytes_read(repository, 300)
    assert alone > 40_000
    assert crowded < alone + 1_000_000, f"{alone} bytes read with 1 sibling and {crowded} with 300"


def test_joining_two_long_lists_compares_each_item_a_few_times() -> None:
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


@pytest.mark.parametrize("sets", [[], [{1, 2}, {2, 1}]], ids=["hashable", "with_sets"])
def test_joined_lists_keep_order_and_equal_items_once(sets: list[Any]) -> None:
    first = [{"id": 1, "tags": ["x"]}, 2, None, [1, [2]]]
    second = [{"tags": ["x"], "id": 1.0}, 2.0, "2", [1, [2]], {"id": 1}, "2", *sets]
    outputs = {"a": {"rows": list(first)}, "b": {"rows": list(second)}}
    merged = merge_ancestor_outputs(["a", "b"], outputs, {"a": set(), "b": {"a"}})
    assert merged["rows"] == [*first, "2", {"id": 1}, *sets[:1]]
    assert outputs["a"]["rows"] == first and outputs["b"]["rows"] == second
