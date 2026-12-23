"""The decision reads on SQLite: one status query, then the full read when there is something to decide."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.persistence.columns import select_list
from stabilize.persistence.sqlite.converters import row_to_stage
from stabilize.persistence.store.decision_defaults import (
    COMPLETE,
    HALTED,
    READINESS_MARKERS,
    SHARED_KEYS,
    STILL_ACTIVE,
    WAITED_FOR,
)

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution
    from stabilize.models.status import WorkflowStatus
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store.decision_defaults import SharedKey

_STAGE = select_list("stage_executions", "sqlite")


def _in(names: Iterable[str]) -> str:
    return ", ".join(f"'{name}'" for name in names)


_UPSTREAM_IN = (
    "EXISTS (SELECT 1 FROM json_each(COALESCE(NULLIF(s.requisite_stage_ref_ids, ''), '[]')) r "
    "JOIN stage_executions u ON u.execution_id = s.execution_id AND u.ref_id = r.value "
    "WHERE u.stabilize_tenant = s.stabilize_tenant AND u.status IN ({names}))"
)
_JOIN_WAITS = (
    "SELECT 1 FROM stage_executions s WHERE s.id = :id AND s.stabilize_tenant = :tenant "
    "AND s.execution_id = :execution_id AND s.status = 'NOT_STARTED' AND s.join_type = 'AND' "
    + "".join(f"AND instr(COALESCE(s.context, ''), '\"{marker}\"') = 0 " for marker in READINESS_MARKERS)
    + f"AND {_UPSTREAM_IN.format(names=_in(WAITED_FOR))} AND NOT {_UPSTREAM_IN.format(names=_in(HALTED))}"
)
_WORKFLOW_WAITS = (
    "SELECT 1 FROM pipeline_executions p WHERE p.id = :id AND p.stabilize_tenant = :tenant "
    f"AND (p.status IN ({_in(COMPLETE)}) OR (COALESCE(p.is_canceled, 0) = 0 AND (p.status = 'PAUSED' OR ("
    f"SELECT MAX(t.status IN ({_in(STILL_ACTIVE)})) = 1 AND MAX(t.status = 'TERMINAL') = 0 "
    "AND (MAX(t.status = 'RUNNING') = 1 OR MAX(t.status = 'STOPPED') = 0) "
    "FROM stage_executions t WHERE t.execution_id = p.id AND t.parent_stage_id IS NULL "
    "AND t.stabilize_tenant = p.stabilize_tenant))))"
)


class SqliteDecisionMixin:
    tenant: str

    if TYPE_CHECKING:

        def _get_connection(self) -> sqlite3.Connection: ...

        def retrieve(self, execution_id: str) -> Workflow: ...

        def retrieve_stage(self, stage_id: str) -> StageExecution: ...

    def _waits(self, sql: str, key: dict[str, Any]) -> bool:
        return self._get_connection().execute(sql, {**key, "tenant": self.tenant}).fetchone() is not None

    def retrieve_to_complete(self, execution_id: str) -> Workflow | None:
        if self._waits(_WORKFLOW_WAITS, {"id": execution_id}):
            return None
        return self.retrieve(execution_id)

    def retrieve_to_start(self, stage_id: str, execution_id: str) -> StageExecution | None:
        if self._waits(_JOIN_WAITS, {"id": stage_id, "execution_id": execution_id}):
            return None
        return self.retrieve_stage(stage_id)

    def retrieve_sharing(
        self, execution_id: str, key: SharedKey, value: str, statuses: Iterable[WorkflowStatus]
    ) -> list[StageExecution]:
        if key not in SHARED_KEYS:
            raise ValueError(f"stages do not share a {key!r}")
        rows = self._get_connection().execute(
            f"SELECT {_STAGE} FROM stage_executions WHERE execution_id = :execution_id AND {key} = :value "
            f"AND status IN ({_in(status.name for status in statuses)}) AND stabilize_tenant = :tenant ORDER BY id",
            {"execution_id": execution_id, "value": value, "tenant": self.tenant},
        )
        return [row_to_stage(row) for row in rows.fetchall()]
