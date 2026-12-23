from __future__ import annotations

import re
from typing import Any

import pytest

from stabilize.queue import Queue
from stabilize.queue.messages import RunTask, StartStage, get_message_type_name
from stabilize.queue.postgres_claim import CLAIM_SQL
from stabilize.queue.sqlite import SqliteQueue

CLAIM_0_38_0 = (
    "UPDATE queue_messages "
    "SET locked_until = NOW() + %(lock_seconds)s * INTERVAL '1 second', attempts = attempts + 1 "
    "WHERE id = ANY(ARRAY("
    "SELECT id FROM queue_messages "
    "WHERE deliver_at <= NOW() AND stabilize_tenant = %(tenant)s "
    "AND (locked_until IS NULL OR locked_until < NOW()) "
    "AND (attempts < %(max_attempts)s OR (store_retry_since IS NOT NULL "
    "AND store_retry_since > NOW() - %(budget)s * INTERVAL '1 second')) "
    "ORDER BY deliver_at LIMIT %(limit)s FOR UPDATE SKIP LOCKED)) "
    "RETURNING id, message_type, payload::text AS payload, attempts, store_retries, deliver_at, "
    "EXTRACT(EPOCH FROM (NOW() - deliver_at)) AS ready_for"
)


def _run_task(task_type: str, stage_id: str) -> RunTask:
    return RunTask(
        execution_type="PIPELINE", execution_id="wf", stage_id=stage_id, task_id=f"t-{stage_id}", task_type=task_type
    )


def _push_three(queue: Queue) -> None:
    queue.push(_run_task("alpha", "s1"))
    queue.push(_run_task("beta", "s2"))
    queue.push(StartStage(execution_type="PIPELINE", execution_id="wf", stage_id="s3"))


def _claimed(messages: list[Any]) -> list[tuple[str, str]]:
    return sorted((get_message_type_name(m), getattr(m, "task_type", "")) for m in messages)


def test_poll_many_leaves_the_run_tasks_of_a_skipped_type_unclaimed(queue: Queue) -> None:
    _push_three(queue)
    try:
        first = queue.poll_many(10, skip=frozenset({"alpha"}))
    except TypeError:
        pytest.fail("poll_many takes no task types to skip")
    assert _claimed(first) == [("RunTask", "beta"), ("StartStage", "")]
    assert _claimed(queue.poll_many(10, skip=frozenset({"beta", "gamma"}))) == [("RunTask", "alpha")]


def test_poll_many_claims_every_deliverable_message(queue: Queue) -> None:
    _push_three(queue)
    assert _claimed(queue.poll_many(10)) == [("RunTask", "alpha"), ("RunTask", "beta"), ("StartStage", "")]
    assert queue.poll_many(10) == []


def test_a_start_stage_is_claimed_whatever_is_skipped(queue: Queue) -> None:
    _push_three(queue)
    try:
        claimed = queue.poll_many(10, skip=frozenset({"alpha", "beta", ""}))
    except TypeError:
        pytest.fail("poll_many takes no task types to skip")
    assert _claimed(claimed) == [("StartStage", "")]


def _statements(queue: SqliteQueue, **kwargs: Any) -> list[str]:
    seen: list[str] = []
    connection = queue._get_connection()
    connection.set_trace_callback(seen.append)
    try:
        queue.poll_many(5, **kwargs)
    finally:
        connection.set_trace_callback(None)
    selects = [" ".join(statement.split()) for statement in seen if statement.lstrip().upper().startswith("SELECT")]
    return [re.sub(r"'\d{4}-\d\d-\d\dT[^']*'", "'<time>'", statement) for statement in selects]


def _sqlite_queue() -> SqliteQueue:
    queue = SqliteQueue(connection_string="sqlite:///:memory:", table_name="queue_messages")
    queue._create_table()
    queue.clear()
    _push_three(queue)
    return queue


def test_the_sqlite_claim_reads_the_task_type_only_while_a_type_is_skipped() -> None:
    plain = _statements(_sqlite_queue())
    assert len(plain) == 1, plain
    assert "task_type" not in plain[0]
    try:
        empty = _statements(_sqlite_queue(), skip=frozenset())
        skipping = _statements(_sqlite_queue(), skip=frozenset({"alpha"}))
    except TypeError:
        pytest.fail("poll_many takes no task types to skip")
    assert empty == plain
    assert len(skipping) == 1, skipping
    assert "task_type" in skipping[0]
    assert (
        skipping[0].replace(
            " AND NOT (message_type = 'RunTask' AND json_extract(payload, '$.task_type') IN ('alpha'))", ""
        )
        == plain[0]
    )


def test_the_postgres_claim_is_the_0_38_0_statement_while_nothing_is_skipped() -> None:
    assert CLAIM_SQL.format(table="queue_messages", held_by="", skip="") == CLAIM_0_38_0
