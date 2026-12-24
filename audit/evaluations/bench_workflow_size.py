"""Stage rows read and time spent per stage, for a fan-out, a chain and a diamond of two sizes (#153).

Runs against whichever stabilize the interpreter has installed, on SQLite and on the PostgreSQL that
STABILIZE_PROBE_DSN names. The rows are counted; the times depend on the machine.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

from _backends import backends
from _engine import processor, stage, start, workflow

import stabilize
from stabilize import StageExecution, Task, TaskRegistry, TaskResult
from stabilize.models.status import WorkflowStatus

SIZES = (20, 100)


class Blob(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={f"blob_{stage.ref_id}": "x" * 10_000})


def shape(kind: str, n: int) -> list[StageExecution]:
    if kind == "chain":
        return [stage(f"s{i}", ["blob"], needs={f"s{i - 1}"} if i else set()) for i in range(n)]
    leaves = [stage(f"s{i}", ["blob"], needs={"root"}) for i in range(n - 1)]
    if kind == "fan_out":
        return [stage("root", ["blob"]), *leaves]
    leaves.pop()
    return [stage("root", ["blob"]), *leaves, stage("join", ["blob"], needs={s.ref_id for s in leaves})]


def measure(store: Any, queue: Any, kind: str, n: int) -> tuple[float, float]:
    registry = TaskRegistry()
    registry.register("blob", Blob())
    engine = processor(store, queue, registry)
    workflow_id = start(store, queue, workflow(shape(kind, n), application="size"))
    built = [0]
    original = StageExecution.__init__

    def counting(self: StageExecution, *args: Any, **kwargs: Any) -> None:
        built[0] += 1
        original(self, *args, **kwargs)

    StageExecution.__init__ = counting  # type: ignore[method-assign]
    begin = last = time.monotonic()
    try:
        idle = 0
        while idle < 20:
            if engine.process_one():
                idle, last = 0, time.monotonic()
                continue
            idle += 1
            time.sleep(0.005)
    finally:
        StageExecution.__init__ = original  # type: ignore[method-assign]
    status = store.retrieve(workflow_id).status
    if status != WorkflowStatus.SUCCEEDED:
        raise SystemExit(f"FAIL {kind} of {n} stages ended {status.name}")
    return built[0] / n, 1000 * (last - begin) / n


def main() -> None:
    print(f"stabilize {stabilize.__version__}: per stage, at {SIZES[0]} and at {SIZES[1]} stages")
    for name, backend in backends():
        with backend() as (store, queue):
            for kind in ("fan_out", "chain", "diamond"):
                (rows_a, ms_a), (rows_b, ms_b) = (measure(store, queue, kind, n) for n in SIZES)
                counted = f"rows {rows_a:7.1f} -> {rows_b:7.1f}"
                print(f"{name:<9} {kind:<8} {counted}   ms {ms_a:7.1f} -> {ms_b:7.1f}", flush=True)


if __name__ == "__main__":
    main()
