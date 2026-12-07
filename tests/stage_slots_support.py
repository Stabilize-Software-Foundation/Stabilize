from __future__ import annotations

import threading
import time
from datetime import timedelta
from typing import Any

from stabilize import StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.tasks.interface import RetryableTask, Task
from tests.audit_support import stage

KEY = "_concurrency_key"
LIMIT = "_concurrency_limit"
WAITING = "_concurrency_waiting_since"
OCCUPYING = frozenset(
    {WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.REDIRECT}
)

SPANS: dict[tuple[str, str], list[float]] = {}
RELEASED: set[tuple[str, str]] = set()
LOCK = threading.Lock()


def _seen(stage: StageExecution) -> tuple[str, str]:
    key = (stage.execution.id, stage.ref_id)
    now = time.monotonic()
    with LOCK:
        span = SPANS.setdefault(key, [now, now])
        span[1] = now
    return key


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        _seen(stage)
        polls = int(stage.context.get("polls", 0)) + 1
        if polls < int(stage.context.get("hold_polls", 3)):
            return TaskResult.running(context={"polls": polls})
        return TaskResult.success()


class Gate(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        key = _seen(stage)
        with LOCK:
            released = key in RELEASED
        return TaskResult.success() if released else TaskResult.running()


class Trip(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        key = _seen(stage)
        with LOCK:
            released = key in RELEASED
        return TaskResult.terminal("the holder failed") if released else TaskResult.running()


class Stumble(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        _seen(stage)
        return TaskResult.failed_continue("the holder failed and the workflow goes on")


TASKS: dict[str, Any] = {"hold": Hold, "gate": Gate, "stumble": Stumble, "trip": Trip}


def reset() -> None:
    with LOCK:
        SPANS.clear()
        RELEASED.clear()


def release(workflow_id: str, ref: str) -> None:
    with LOCK:
        RELEASED.add((workflow_id, ref))


def capped(
    ref: str,
    impl: str,
    key: str,
    limit: int,
    needs: set[str] | None = None,
    **context: Any,
) -> StageExecution:
    return stage(ref, [impl], {KEY: key, LIMIT: limit, **context}, needs)


def occupying(repository: WorkflowStore, workflow_id: str, key: str) -> list[str]:
    return sorted(
        s.ref_id
        for s in repository.retrieve(workflow_id).stages
        if s.context.get(KEY) == key and s.status in OCCUPYING
    )


def by_ref(repository: WorkflowStore, workflow_id: str) -> dict[str, StageExecution]:
    return {s.ref_id: s for s in repository.retrieve(workflow_id).stages}


def executed(workflow_id: str) -> list[str]:
    with LOCK:
        return sorted(ref for execution_id, ref in SPANS if execution_id == workflow_id)


def started(repository: WorkflowStore, workflow_id: str) -> list[str]:
    return sorted(s.ref_id for s in repository.retrieve(workflow_id).stages if s.start_time is not None)


def overlapping(workflow_id: str, refs: list[str]) -> list[tuple[str, str]]:
    with LOCK:
        spans = {ref: tuple(SPANS[(workflow_id, ref)]) for ref in refs if (workflow_id, ref) in SPANS}
    pairs = []
    ordered = sorted(spans)
    for index, first in enumerate(ordered):
        for second in ordered[index + 1 :]:
            if spans[first][0] < spans[second][1] and spans[second][0] < spans[first][1]:
                pairs.append((first, second))
    return pairs
