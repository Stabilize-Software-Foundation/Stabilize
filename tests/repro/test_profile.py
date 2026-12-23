from __future__ import annotations

import cProfile
import io
import pstats
import time
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from tests.repro.h import Engine, stage


class Blob(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={f"blob_{s.ref_id}": "x" * 10_000})


def _shape(kind: str, n: int) -> list[StageExecution]:
    if kind == "fan_out":
        return [stage("root", "mark"), *[stage(f"s{i}", "blob", {"root"}) for i in range(n)]]
    if kind == "chain":
        return [stage("s0", "blob"), *[stage(f"s{i}", "blob", {f"s{i - 1}"}) for i in range(1, n)]]
    return [stage("root", "mark"), *[stage(f"s{i}", "blob", {"root"}) for i in range(n)], stage("join", "mark", {f"s{i}" for i in range(n)})]


@pytest.mark.parametrize("kind", ["fan_out", "chain", "diamond"])
@pytest.mark.parametrize("n", [20, 80, 240])
def test_profile(repository: Any, queue: Any, kind: str, n: int, capsys: Any) -> None:
    eng = Engine(repository, queue, {"blob": Blob()})
    wid = eng.start(_shape(kind, n))
    profile = cProfile.Profile()
    begin = time.monotonic()
    if n == 240:
        profile.enable()
    wf = eng.drive(wid, timeout=140, idle=5)
    profile.disable()
    took = time.monotonic() - begin
    with capsys.disabled():
        print(f"\nPROFILE {type(repository).__name__} {kind} n={n} {wf.status.name} {took:.2f}s {1000 * took / n:.1f} ms/stage")
        if n == 240:
            out = io.StringIO()
            pstats.Stats(profile, stream=out).sort_stats("cumulative").print_stats("stabilize", 32)
            print("\n".join(line[-170:] for line in out.getvalue().splitlines() if "stabilize" in line or "ncalls" in line))
    assert wf.status == S.SUCCEEDED
