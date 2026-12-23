"""PostgreSQL execution repository.

Production-grade persistence using native psycopg3 with connection pooling.
Uses singleton ConnectionManager for efficient connection pool sharing.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from stabilize.persistence.borrow import EngineBorrower
from stabilize.persistence.connection import release_pool_once
from stabilize.persistence.held import held, holding, joined, set_apart
from stabilize.persistence.pool_options import (
    DEFAULT_HEALTH_TIMEOUT_SECONDS,
    PoolOptions,
    with_schema,
)
from stabilize.persistence.pool_timeouts import report_unheld
from stabilize.persistence.postgres.decisions import PostgresDecisionMixin
from stabilize.persistence.postgres.helpers import insert_execution, insert_stage, update_stage, upsert_tasks_bulk
from stabilize.persistence.postgres.loads import load_stage, load_workflow
from stabilize.persistence.postgres.maintenance import PostgresMaintenanceMixin
from stabilize.persistence.postgres.queries import get_downstream_stages as _get_downstream_stages
from stabilize.persistence.postgres.queries import (
    get_merged_ancestor_outputs as _get_merged_ancestor_outputs,
)
from stabilize.persistence.postgres.queries import get_synthetic_stages as _get_synthetic_stages
from stabilize.persistence.postgres.queries import get_upstream_stages as _get_upstream_stages
from stabilize.persistence.postgres.signals import PostgresSignalMixin
from stabilize.persistence.postgres.stage_query import PostgresStageQueryMixin
from stabilize.persistence.postgres.workflow_ops import PostgresWorkflowOpsMixin
from stabilize.persistence.schema_check import check_postgres_tables
from stabilize.persistence.stop_signal import acquire
from stabilize.persistence.store import StoreTransaction, WorkflowStore
from stabilize.persistence.store.ids import check_ids
from stabilize.persistence.task_state import capture, commit_captured, restore_versions, versions
from stabilize.persistence.tenancy import (
    EngineSchemaError,
    ModeReader,
    armed,
    postgres_mode,
    refuse_foreign_row,
    require_same_tenant,
    validate_tenant,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from stabilize.models.workflow import Workflow

STORE_TABLES = [
    "pipeline_executions",
    "stage_executions",
    "task_executions",
    "processed_messages",
    "stage_claims",
    "workflow_signals",
    "task_leases",
]

logger = logging.getLogger(__name__)


class PostgresWorkflowStore(
    PostgresSignalMixin,
    PostgresMaintenanceMixin,
    PostgresStageQueryMixin,
    PostgresWorkflowOpsMixin,
    PostgresDecisionMixin,
    WorkflowStore,
):
    """PostgreSQL implementation of WorkflowStore.

    Uses native psycopg3 with connection pooling for database operations.
    Supports concurrent access and provides efficient queries for pipeline
    execution tracking.
    """

    def __init__(
        self,
        connection_string: str,
        schema: str | None = None,
        options: PoolOptions | None = None,
        health_timeout: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
        tenant: str = "",
    ) -> None:
        """Initialize the repository.

        Args:
            connection_string: PostgreSQL connection string
            schema: PostgreSQL schema holding the engine's tables. Applied as a
                search_path connect option, so a deployment whose migrations
                ran with MG_SCHEMA does not need the caller to hand-write one
                into the DSN.
            options: Pool and connection options. With none supplied,
                connections carry a 30 s lock_timeout and no
                statement_timeout.
            health_timeout: Bound on is_healthy()'s wait for a connection.
            tenant: The tenant this store reads and writes; '' in single-tenant mode.
        """
        from stabilize.persistence.connection import get_connection_manager

        self.tenant = validate_tenant(tenant)
        self.connection_string = connection_string
        self._manager = get_connection_manager()
        self._health_timeout = health_timeout
        self.schema = schema
        resolved_options = with_schema(options, schema, connection_string)
        self._pool = self._manager.get_postgres_pool(connection_string, options=resolved_options)
        self._tenant_setting = resolved_options.tenant_setting if resolved_options is not None else None
        self._mode = ModeReader(postgres_mode)
        self._schema_state: BaseException | bool = False
        self._scope = (self.tenant, self._tenant_setting)
        self._engine = EngineBorrower(self._borrow, self.tenant)
        self._reader = EngineBorrower(self._reading, self.tenant)

    @contextmanager
    def _borrow(self) -> Iterator[Any]:
        """Every engine borrow: the pool's connection, admitted against the schema's tenancy mode."""
        with (
            acquire(self._pool) as conn,
            armed(conn, self.tenant, self._tenant_setting, self._mode),
            holding(self._pool, conn, self._scope),
        ):
            self._check_schema_once(conn)
            yield conn

    @contextmanager
    def _reading(self, apart: bool = False) -> Iterator[Any]:
        """A connection for statements that only read.

        The connection this thread already holds from this pool for this tenant, with its open
        transaction, or else a borrow. With *apart*, statements on a held connection run under a
        savepoint, so a failure the caller absorbs does not fail the holder's transaction.
        """
        conn = held(self._pool, self._scope)
        if conn is None:
            with self._borrow() as borrowed:
                yield borrowed
        elif apart:
            with set_apart(conn):
                yield conn
        else:
            with joined(conn):
                yield conn

    def _check_schema_once(self, conn: Any) -> None:
        if self._schema_state is True:
            return
        if self._schema_state is not False:
            raise self._schema_state
        try:
            check_postgres_tables(conn, self.schema, STORE_TABLES, lambda: self._mode.last or "single")
        except EngineSchemaError as exc:
            self._schema_state = exc
            raise
        report_unheld(conn, self._pool)
        self._schema_state = True

    def close(self) -> None:
        release_pool_once(self, self._manager, self._pool)

    def store(self, execution: Workflow) -> None:
        """Store a new workflow with its stages and tasks."""
        check_ids(execution, self.tenant)
        with self._borrow() as conn:
            with conn.cursor() as cur:
                insert_execution(cur, execution, self.tenant)
            conn.commit()

    def retrieve(self, execution_id: str) -> Workflow:
        """Retrieve an execution by ID."""
        with self._reading() as conn:
            return load_workflow(conn, execution_id, self.tenant)

    def store_stage(
        self,
        stage: Any,
        expected_phase: str | None = None,
        connection: Any | None = None,
    ) -> None:
        """Store or update a stage.

        Args:
            stage: The stage to store
            expected_phase: If provided, adds status check to WHERE clause for
                           phase-aware optimistic locking.
            connection: Optional existing connection to use
        """
        if connection:
            with connection.cursor() as cur:
                self._store_stage_impl(cur, stage, expected_phase)
            return
        stage_version, task_versions = stage.version, versions(stage.tasks)
        try:
            with self._borrow() as conn:
                with conn.cursor() as cur:
                    self._store_stage_impl(cur, stage, expected_phase)
                written = capture(stage.tasks)
                conn.commit()
        except Exception:
            stage.version = stage_version
            restore_versions(task_versions)
            raise
        commit_captured(written)

    def _store_stage_impl(
        self,
        cur: Any,
        stage: Any,
        expected_phase: str | None = None,
    ) -> None:
        """Implementation of store_stage using a cursor with optimistic locking."""
        from stabilize.errors import ConcurrencyError

        result = update_stage(cur, stage, self.tenant, expected_phase)
        if result:
            stage.version = result[0] if isinstance(result, tuple) else result.get("version", stage.version + 1)
            if stage.tasks:
                upsert_tasks_bulk(cur, stage.tasks, stage.id, self.tenant, only_changed=True)
            return

        cur.execute("SELECT stabilize_tenant AS owner FROM stage_executions WHERE id = %(id)s", {"id": stage.id})
        owner = cur.fetchone()
        if owner is None:
            insert_stage(cur, stage, stage.execution.id, self.tenant)
            return
        refuse_foreign_row("stage_executions", stage.id, owner["owner"], self.tenant)
        if expected_phase is not None:
            raise ConcurrencyError(
                f"Optimistic lock failed for stage {stage.id} "
                f"(version {stage.version}, expected_phase {expected_phase}). "
                f"Another process has modified this stage."
            )
        raise ConcurrencyError(
            f"Optimistic lock failed for stage {stage.id} (version {stage.version}). "
            f"Another process has modified this stage."
        )

    def add_stage(self, stage: Any) -> None:
        """Add a new stage."""
        self.store_stage(stage)

    def remove_stage(self, execution: Workflow, stage_id: str) -> None:
        """Remove a stage."""
        with self._borrow() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM stage_executions WHERE id = %(id)s AND stabilize_tenant = %(tenant)s",
                    {"id": stage_id, "tenant": self.tenant},
                )
            conn.commit()

    def retrieve_stage(self, stage_id: str) -> Any:
        """Retrieve a single stage by ID."""
        with self._reading() as conn:
            return load_stage(conn, stage_id, self.tenant)

    def get_upstream_stages(self, execution_id: str, stage_ref_id: str) -> list[Any]:
        """Get upstream stages with tasks loaded."""
        return _get_upstream_stages(self._reader, execution_id, stage_ref_id)

    def get_downstream_stages(self, execution_id: str, stage_ref_id: str) -> list[Any]:
        """Get downstream stages with tasks loaded."""
        return _get_downstream_stages(self._reader, execution_id, stage_ref_id)

    def get_synthetic_stages(self, execution_id: str, parent_stage_id: str) -> list[Any]:
        """Get synthetic stages with tasks loaded."""
        return _get_synthetic_stages(self._reader, execution_id, parent_stage_id)

    def get_merged_ancestor_outputs(self, execution_id: str, stage_ref_id: str) -> dict[str, Any]:
        """Get merged outputs from all ancestor stages."""
        return _get_merged_ancestor_outputs(self._reader, execution_id, stage_ref_id)

    @contextmanager
    def transaction(self, queue: Any | None = None) -> Iterator[StoreTransaction]:
        """Create an atomic transaction for store + queue operations."""
        from stabilize.events.txn_scope import (
            abort_store_transaction,
            begin_store_transaction,
            commit_store_transaction,
        )
        from stabilize.persistence.postgres.transaction import PostgresTransaction
        from stabilize.persistence.store.slot_wake import wake_freed

        require_same_tenant(store=self, queue=queue)
        with self._borrow() as conn:
            txn = PostgresTransaction(conn, self, queue)
            # Bind a thread-local scope so event recording inside this block
            # joins the transaction (same-database event stores) and bus
            # publication is deferred until after commit.
            begin_store_transaction(conn, getattr(self, "connection_string", None))
            try:
                yield txn
                txn.before_commit()
                conn.commit()
                txn.on_commit()
            except Exception:
                conn.rollback()
                txn.rollback_versions()
                abort_store_transaction()
                raise
            commit_store_transaction()
        wake_freed(self, queue, txn.freed)
