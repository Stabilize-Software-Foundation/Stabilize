from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Iterator
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.errors import ConcurrencyError, TransientError
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence.transaction import TransactionHelper
from tests.flow_engine import Engine, show, stage

MESSAGES = {"plain": "plain text", "nul": "nul \x00 inside", "surrogate": "lone \ud800 surrogate"}


@pytest.fixture
def unlogged() -> Iterator[None]:
    """No captured log in the report of the test, which pytest-xdist cannot send with a lone surrogate in it."""
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


@pytest.mark.usefixtures("unlogged")
@pytest.mark.parametrize("message", sorted(MESSAGES))
def test_an_odd_exception_message_still_ends_the_task(repository: Any, queue: Any, message: str) -> None:
    runs: list[int] = []

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise ValueError(MESSAGES[message])

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, ascii(f"runs={len(runs)} {show(wf, eng)}")
    assert len(runs) == 1


@pytest.mark.parametrize("code", [None, "AccessDenied", 403])
def test_a_vendor_error_code_still_ends_the_task(repository: Any, queue: Any, code: Any) -> None:
    runs: list[int] = []

    class VendorError(Exception):
        error_code = code

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise VendorError("denied")

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, f"runs={len(runs)} {show(wf, eng)}"
    assert len(runs) == 1


def test_an_exception_that_cannot_describe_itself_still_ends_the_task(repository: Any, queue: Any) -> None:
    runs: list[int] = []

    class MuteError(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no text")

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise MuteError

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, f"runs={len(runs)} {show(wf, eng)}"
    assert len(runs) == 1 and wf.stages[0].context["exception"]["details"]["error"], wf.stages[0].context


def test_an_exception_that_cannot_describe_itself_is_named_by_its_type() -> None:
    from stabilize.errors import error_text

    class MuteError(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no text")

    assert error_text(MuteError()) == "MuteError (str() of it raised RuntimeError)"
    assert error_text(ValueError("said")) == "said"


@pytest.mark.parametrize("update", [{("a", "b"): 1}, "text"], ids=["tuple_key", "not_a_mapping"])
def test_a_retry_context_that_cannot_be_stored_ends_the_task(repository: Any, queue: Any, update: Any) -> None:
    runs: list[int] = []

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise TransientError("busy", context_update=update)

    eng = Engine(repository, queue, {"boom": Boom()})
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert wf.status == S.TERMINAL, f"runs={len(runs)} {show(wf, eng)}"
    assert len(runs) == 1 and "context_update" in str(wf.stages[0].context["exception"])


@pytest.mark.parametrize("hint", [float("inf"), float("nan"), 1e15, -5.0], ids=["inf", "nan", "huge", "negative"])
def test_an_odd_retry_after_does_not_run_the_task_in_a_circle(repository: Any, queue: Any, hint: float) -> None:
    runs: list[int] = []

    class Boom(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            raise TransientError("busy", retry_after=hint)

    slow = {"task_backoff_min_delay_ms": 600_000, "task_backoff_max_delay_ms": 600_000}
    eng = Engine(repository, queue, {"boom": Boom()}, **slow)
    wf = eng.run([stage("a", "boom")], timeout=8)
    assert not eng.errors, f"runs={len(runs)} {show(wf, eng)}"
    assert len(runs) == 1 and wf.status == S.RUNNING


@pytest.mark.parametrize("critical", [False, True])
def test_a_stale_stage_is_reported_without_waiting(repository: Any, queue: Any, critical: bool) -> None:
    wf = Workflow.create(application="repro", name="x", stages=[stage("a", "mark")])
    repository.store(wf)
    stale = repository.retrieve_stage(wf.stages[0].id)
    fresh = repository.retrieve_stage(wf.stages[0].id)
    fresh.context["n"] = 1
    repository.store_stage(fresh)
    helper = TransactionHelper(repository, queue)
    begin = time.monotonic()
    with pytest.raises(ConcurrencyError):
        (helper.execute_atomic_critical if critical else helper.execute_atomic)(stage=stale, handler_name="x")
    took = time.monotonic() - begin
    assert took < 1.5, f"the conflict was reported after {took:.2f}s"


def test_the_error_handling_settings_take_effect(repository: Any, queue: Any, monkeypatch: Any) -> None:
    monkeypatch.setenv("STABILIZE_ERROR_MAX_RETRIES", "1")
    calls: list[int] = []

    def locked(*_a: Any, **_k: Any) -> Any:
        calls.append(1)
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(repository, "transaction", locked)
    with pytest.raises(sqlite3.OperationalError):
        TransactionHelper(repository, queue).execute_atomic_critical(handler_name="x")
    assert len(calls) == 2, f"{len(calls)} attempts with STABILIZE_ERROR_MAX_RETRIES=1"


def test_a_result_survives_a_row_that_keeps_changing(repository: Any, queue: Any, monkeypatch: Any) -> None:
    runs: list[int] = []
    conflicts = [5]
    original = repository.retrieve_stage

    class Work(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            return TaskResult.success(outputs={"answer": 42})

    def retrieve_stage(stage_id: str) -> StageExecution:
        row = original(stage_id)
        if runs and conflicts[0] > 0:
            conflicts[0] -= 1
            other = original(stage_id)
            other.context["beat"] = conflicts[0]
            repository.store_stage(other)
        return row

    eng = Engine(repository, queue, {"work": Work()}, concurrency_min_delay_ms=1, concurrency_max_delay_ms=5)
    wf_id = eng.start([stage("a", "work")])
    monkeypatch.setattr(repository, "retrieve_stage", retrieve_stage)
    wf = eng.drive(wf_id, timeout=40, idle=4)
    assert conflicts == [0]
    assert wf.status == S.SUCCEEDED, f"a finished result was lost: {show(wf, eng)}"
    assert wf.stages[0].outputs["answer"] == 42 and len(runs) == 1, f"runs={len(runs)} {show(wf, eng)}"
