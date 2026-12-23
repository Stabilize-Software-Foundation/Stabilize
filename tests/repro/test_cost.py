from __future__ import annotations

import time
from typing import Any

import pytest

from stabilize import Workflow
from stabilize.models.status import WorkflowStatus as S
from tests.repro.h import stage


@pytest.mark.parametrize("siblings", [1, 300])
def test_c61_reading_ancestor_outputs_does_not_grow_with_siblings(repository: Any, queue: Any, siblings: int, record_property: Any) -> None:
    stages = [stage("root", "mark"), *[stage(f"s{i}", "mark", {"root"}) for i in range(siblings)], stage("leaf", "mark", {"s0"})]
    for s in stages[:-1]:
        s.status = S.SUCCEEDED
        s.outputs = {f"o_{s.ref_id}": "x" * 20_000}
    wf = Workflow.create(application="repro", name="cost", stages=stages)
    repository.store(wf)
    best = min(_time(repository, wf.id) for _ in range(5))
    print(f"C61 siblings={siblings} best={best * 1000:.2f}ms backend={type(repository).__name__}")
    assert best < 0.004, f"{best * 1000:.2f} ms with {siblings} siblings"


def _time(repository: Any, wid: str) -> float:
    begin = time.perf_counter()
    merged = repository.get_merged_ancestor_outputs(wid, "leaf")
    took = time.perf_counter() - begin
    assert set(merged) == {"o_root", "o_s0"}
    return took
