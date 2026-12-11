from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from stabilize.models.stage import StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.models.task import TaskExecution
from stabilize.models.workflow import Workflow
from stabilize.persistence.pool_options import PoolOptions
from tests.mg_support import scratch_database, stabilize

psycopg = pytest.importorskip("psycopg")
psycopg_pool = pytest.importorskip("psycopg_pool")

POOL_WAIT = 2.0
ENGINE_TABLES = (
    "pipeline_executions",
    "stage_executions",
    "task_executions",
    "queue_messages",
    "queue_messages_dlq",
    "processed_messages",
    "stage_claims",
    "task_leases",
)


@pytest.fixture()
def db(postgres_container: Any) -> Iterator[str]:
    with scratch_database(postgres_container, "pool1") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        yield url


def _store(url: str, size: int) -> Any:
    from stabilize.persistence.postgres import PostgresWorkflowStore

    return PostgresWorkflowStore(url, options=PoolOptions(min_size=1, max_size=size, acquire_timeout=POOL_WAIT))


def _running(store: Any, count: int = 1) -> list[StageExecution]:
    stages = []
    now = int(time.time() * 1000)
    for index in range(count):
        task = TaskExecution.create(name="t", implementing_class="noop", stage_start=True, stage_end=True)
        stage = StageExecution(ref_id="s0", type="noop", name="S0", tasks=[task])
        workflow = Workflow.create(application="pool", name=f"w{index}", stages=[stage])
        workflow.status = WorkflowStatus.RUNNING
        workflow.start_time = now
        workflow.queue_table = "queue_messages"
        stage.status = WorkflowStatus.RUNNING
        stage.start_time = now
        task.status = WorkflowStatus.RUNNING
        task.start_time = now
        store.store(workflow)
        stages.append(stage)
    return stages


def _finish(txn: Any, stage: StageExecution) -> None:
    stage.status = WorkflowStatus.SUCCEEDED
    stage.end_time = int(time.time() * 1000)
    txn.store_stage(stage)


def _without_a_second_connection(action: Any, what: str) -> Any:
    started = time.monotonic()
    try:
        result = action()
    except psycopg_pool.PoolTimeout as waited:
        pytest.fail(f"{what} waited {time.monotonic() - started:.1f} s for a second connection: {waited}")
    assert time.monotonic() - started < POOL_WAIT, f"{what} took {time.monotonic() - started:.1f} s"
    return result


def test_the_signal_storage_check_inside_a_transaction_needs_no_second_connection(db: str) -> None:
    store = _store(db, 1)
    try:

        def check() -> bool:
            with store.transaction():
                return bool(store.supports_signal_storage())

        assert _without_a_second_connection(check, "the signal storage check inside a transaction") is True
    finally:
        store.close()


def test_a_transaction_that_stores_a_finished_stage_commits_on_a_pool_of_one(db: str) -> None:
    seeded = _store(db, 3)
    try:
        (stage,) = _running(seeded)
    finally:
        seeded.close()
    store = _store(db, 1)
    try:

        def finish() -> None:
            with store.transaction() as txn:
                _finish(txn, stage)

        _without_a_second_connection(finish, "storing a finished stage as the first transaction of a store")
        assert store.retrieve_stage(stage.id).status == WorkflowStatus.SUCCEEDED
    finally:
        store.close()


def test_eight_transactions_that_each_store_a_finished_stage_commit_on_a_pool_of_eight(db: str) -> None:
    seeded = _store(db, 3)
    try:
        stages = _running(seeded, 8)
    finally:
        seeded.close()
    store = _store(db, 8)
    all_hold = threading.Barrier(8, timeout=30)
    failures: list[str] = []

    def finish(stage: StageExecution) -> None:
        try:
            with store.transaction() as txn:
                all_hold.wait()
                _finish(txn, stage)
        except Exception as error:
            failures.append(f"{type(error).__name__}: {error}")

    try:
        threads = [threading.Thread(target=finish, args=(stage,)) for stage in stages]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        assert not failures, f"{len(failures)} of 8 transactions failed: {failures[:3]}"
        assert [store.retrieve_stage(stage.id).status for stage in stages] == [WorkflowStatus.SUCCEEDED] * 8
    finally:
        store.close()


@pytest.fixture()
def ungranted(db: str) -> Iterator[tuple[str, Any]]:
    role = f"pool_probe_{uuid.uuid4().hex[:10]}"
    password = uuid.uuid4().hex
    owner = psycopg.connect(db, autocommit=True)
    owner.execute(f"CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'")
    owner.execute(f'GRANT USAGE ON SCHEMA public TO "{role}"')
    for table in ENGINE_TABLES:
        owner.execute(f'GRANT SELECT, INSERT, UPDATE, DELETE ON public."{table}" TO "{role}"')
    owner.execute(f'GRANT SELECT ON public.stabilize_tenancy TO "{role}"')
    owner.execute(f'GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO "{role}"')
    parts = urlsplit(db)
    host = parts.hostname or "127.0.0.1"
    port = f":{parts.port}" if parts.port else ""
    url = urlunsplit((parts.scheme, f"{role}:{password}@{host}{port}", parts.path, parts.query, ""))

    def grant() -> None:
        owner.execute(f'GRANT SELECT, INSERT, UPDATE, DELETE ON public.workflow_signals TO "{role}"')

    try:
        yield url, grant
    finally:
        owner.execute(f'DROP OWNED BY "{role}"')
        owner.execute(f'DROP ROLE "{role}"')
        owner.close()


def test_a_role_without_the_signal_table_still_commits_a_finished_stage_on_a_pool_of_one(
    db: str, ungranted: tuple[str, Any]
) -> None:
    url, _ = ungranted
    with psycopg.connect(url) as plain, pytest.raises(psycopg.errors.InsufficientPrivilege):
        plain.execute("SELECT 1 FROM workflow_signals WHERE FALSE")
    seeded = _store(db, 3)
    try:
        (stage,) = _running(seeded)
    finally:
        seeded.close()
    store = _store(url, 1)
    try:

        def finish() -> bool:
            with store.transaction() as txn:
                _finish(txn, stage)
                return bool(store.supports_signal_storage())

        assert _without_a_second_connection(finish, "storing a finished stage without the signal table") is False
        assert store.retrieve_stage(stage.id).status == WorkflowStatus.SUCCEEDED
    finally:
        store.close()


def test_an_expired_refusal_is_checked_again_without_a_second_connection(
    ungranted: tuple[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from stabilize.persistence.postgres import signals

    monkeypatch.setattr(signals, "SIGNAL_STORAGE_RETRY_SECONDS", 0.3)
    url, grant = ungranted
    store = _store(url, 1)
    try:
        assert store.supports_signal_storage() is False
        time.sleep(0.4)

        def inside() -> bool:
            with store.transaction():
                return bool(store.supports_signal_storage())

        assert _without_a_second_connection(inside, "the check after its refusal expired") is False
        grant()
        time.sleep(0.4)
        assert _without_a_second_connection(inside, "the check after the grant") is True
        assert store.supports_signal_storage() is True
    finally:
        store.close()


def test_the_check_outside_a_transaction_finds_the_table_again_after_the_grant(
    ungranted: tuple[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from stabilize.persistence.postgres import signals

    monkeypatch.setattr(signals, "SIGNAL_STORAGE_RETRY_SECONDS", 0.3)
    url, grant = ungranted
    store = _store(url, 1)
    try:
        assert store.supports_signal_storage() is False
        grant()
        assert store.supports_signal_storage() is False, "the refusal was dropped before it expired"
        time.sleep(0.4)
        assert store.supports_signal_storage() is True
    finally:
        store.close()


def test_a_read_inside_a_transaction_sees_what_the_transaction_has_written(db: str) -> None:
    store = _store(db, 3)
    try:
        (stage,) = _running(store)
        seen: dict[str, str] = {}

        def outside() -> None:
            seen["another thread"] = store.retrieve_stage(stage.id).status.name

        with store.transaction() as txn:
            _finish(txn, stage)
            seen["the same thread"] = store.retrieve_stage(stage.id).status.name
            reader = threading.Thread(target=outside)
            reader.start()
            reader.join(timeout=10)
        assert seen == {"the same thread": "SUCCEEDED", "another thread": "RUNNING"}, (
            f"before the commit, reads of the stage returned {seen}"
        )
        assert store.retrieve_stage(stage.id).status == WorkflowStatus.SUCCEEDED
    finally:
        store.close()


def test_a_read_after_a_failed_statement_in_its_transaction_fails_at_once_on_a_pool_of_one(db: str) -> None:
    store = _store(db, 1)
    try:
        (stage,) = _running(store)
        started = time.monotonic()
        with pytest.raises(psycopg.Error) as refused, store.transaction() as txn:
            with pytest.raises(psycopg.errors.UndefinedTable):
                txn._conn.execute("SELECT 1 FROM no_such_table")
            store.retrieve_stage(stage.id)
        waited = time.monotonic() - started
        assert refused.value.sqlstate == "25P02", f"the read failed with {refused.value!r} after {waited:.1f} s"
        assert waited < POOL_WAIT, f"the read took {waited:.1f} s"
        assert store.retrieve_stage(stage.id).status == WorkflowStatus.RUNNING
    finally:
        store.close()
