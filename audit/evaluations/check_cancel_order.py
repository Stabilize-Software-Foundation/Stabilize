"""Whether a canceled workflow ends alike in every order in which its stages are canceled.

Usage: check_cancel_order.py SEED [SECONDS]
It draws workflows of three or four stages, cancels each subset of the open stages, and compares the status that
CompleteWorkflowHandler decides with the status it decides when all of them are canceled.
"""

from __future__ import annotations

import collections
import itertools
import random
import sys
import time
from types import SimpleNamespace
from typing import Any

from stabilize import StageExecution, Workflow
from stabilize.dag.concurrency import WAITING
from stabilize.handlers.complete_workflow import CompleteWorkflowHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteWorkflow

OPEN = ["RUNNING", "NOT_STARTED", "WAITING", "SUSPENDED", "PAUSED", "BUFFERED"]
ENDED = ["SUCCEEDED", "SKIPPED", "FAILED_CONTINUE", "STOPPED", "THEN_FAIL", "CANCELED", "TERMINAL"]
HELD = ["NOT_STARTED", "NOT_STARTED", "CANCELED", "SKIPPED"]
JOINS = [JoinType.AND, JoinType.AND, JoinType.OR, JoinType.MULTI_MERGE, JoinType.DISCRIMINATOR]


class Handler(CompleteWorkflowHandler):
    def __init__(self) -> None:
        self.handler_config = SimpleNamespace(max_stage_wait_retries=100)
        self.retry_delay = None

    def push_marked(self, *args: Any, **kwargs: Any) -> None:
        pass


def drawn(rng: random.Random) -> list[StageExecution]:
    stages: list[StageExecution] = []
    for i in range(rng.choice([3, 4])):
        needs = {f"s{j}" for j in range(i) if rng.random() < 0.4}
        stage = StageExecution(ref_id=f"s{i}", name=f"s{i}", type="t", requisite_stage_ref_ids=needs)
        if len(needs) > 1:
            stage.join_type = rng.choice(JOINS)
        upstream = [other for other in stages if other.ref_id in needs]
        done = [other.ref_id for other in upstream if other.status in (S.SUCCEEDED, S.SKIPPED, S.FAILED_CONTINUE)]
        able = len(done) == len(upstream) if stage.join_type == JoinType.AND else bool(done)
        state = rng.choice(OPEN + ENDED if able else HELD)
        if state == "WAITING":
            stage.context[WAITING] = 1
        if state == "THEN_FAIL":
            stage.context["completeOtherBranchesThenFail"] = True
        stage.status = S[{"WAITING": "NOT_STARTED", "THEN_FAIL": "STOPPED"}.get(state, state)]
        if stage.join_type == JoinType.MULTI_MERGE and stage.status != S.NOT_STARTED:
            stage.context["_mm_consumed"] = [ref for ref in done if rng.random() < 0.6] or done[:1]
        stages.append(stage)
    return stages


def differences(handler: Handler, stages: list[StageExecution]) -> tuple[S | None, list[str]]:
    workflow = Workflow.create(application="audit", name="audit", stages=stages)
    workflow.status, workflow.is_canceled = S.RUNNING, True
    message = CompleteWorkflow(execution_type="PIPELINE", execution_id=workflow.id)
    start = {stage.ref_id: stage.status for stage in stages}
    still = [stage.ref_id for stage in stages if not stage.status.is_complete]

    def ends(canceled: tuple[str, ...]) -> S | None:
        for stage in stages:
            stage.status = S.CANCELED if stage.ref_id in canceled else start[stage.ref_id]
        return handler._determine_final_status(workflow, message)

    final = ends(tuple(still))
    found = ["no end"] if final is None else []
    for size in range(len(still)):
        for canceled in itertools.combinations(still, size):
            early = ends(canceled)
            if final is not None and early not in (None, final):
                found.append(f"{early.name} instead of {final.name} after {canceled} of {still}")
    return final, found


def main() -> int:
    rng = random.Random(int(sys.argv[1]))
    until = time.monotonic() + float(sys.argv[2] if len(sys.argv) > 2 else 50)
    handler, ends, wrong, first = Handler(), collections.Counter[str](), 0, ""
    while time.monotonic() < until:
        final, found = differences(handler, drawn(rng))
        ends[str(final)] += 1
        wrong += bool(found)
        first = first or "; ".join(found[:1])
    print(f"[{'FAIL' if wrong else 'PASS'}] {wrong} of {ends.total()} workflows differ {dict(ends)} {first}")
    return int(bool(wrong) or not ends)


if __name__ == "__main__":
    sys.exit(main())
