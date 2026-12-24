"""The SQLite transaction's concurrency-slot and mutex-wake statements."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import KEY, OCCUPYING_NAMES, WAITING
from stabilize.persistence.store.slot_wake import OutsideDeliveryPushMixin
from stabilize.queue.message_ids import owner_prefix

if TYPE_CHECKING:
    import sqlite3

START_STAGE = "StartStage"
_HOLDING = ", ".join(f"'{name}'" for name in OCCUPYING_NAMES)
_KEY_PATH = f"'$.\"{KEY}\"'"
_WAITING_PATH = f"'$.\"{WAITING}\"'"
_UNPROCESSED = (
    "NOT EXISTS (SELECT 1 FROM processed_messages AS p "
    "WHERE p.message_id = :key_prefix || q.id AND p.stabilize_tenant = :tenant)"
)


class SqliteSlotTransactionMixin(OutsideDeliveryPushMixin):
    _conn: sqlite3.Connection
    _tenant: str
    _queue: Any
    _queue_table: str
    _due_in: float | None

    def count_slot_holders(self, execution_id: str, key: str) -> int:
        row = self._conn.execute(
            "SELECT count(*) FROM stage_executions WHERE execution_id = :execution_id "
            f"AND stabilize_tenant = :tenant AND status IN ({_HOLDING}) "
            f"AND json_extract(context, {_KEY_PATH}) = :key",
            {"execution_id": execution_id, "tenant": self._tenant, "key": key},
        ).fetchone()
        return int(row[0]) if row else 0

    def waiting_stage_ids(self, execution_id: str, key: str, limit: int) -> list[str]:
        rows = self._conn.execute(
            "SELECT id FROM stage_executions WHERE execution_id = :execution_id "
            "AND stabilize_tenant = :tenant AND status = 'NOT_STARTED' "
            f"AND json_extract(context, {_KEY_PATH}) = :key "
            f"AND json_extract(context, {_WAITING_PATH}) IS NOT NULL "
            f"ORDER BY json_extract(context, {_WAITING_PATH}), id LIMIT :limit",
            {"execution_id": execution_id, "tenant": self._tenant, "key": key, "limit": int(limit)},
        ).fetchall()
        return [str(row[0]) for row in rows]

    def release_claim(self, execution_id: str, claim_key: str, stage_id: str) -> bool:
        cursor = self._conn.execute(
            "DELETE FROM stage_claims WHERE execution_id = :execution_id AND claim_key = :claim_key "
            "AND stage_id = :stage_id AND stabilize_tenant = :tenant",
            {"execution_id": execution_id, "claim_key": claim_key, "stage_id": stage_id, "tenant": self._tenant},
        )
        return bool(cursor.rowcount)

    def mutex_waiter_ids(self, execution_id: str, mutex_key: str) -> list[str]:
        rows = self._conn.execute(
            "SELECT id FROM stage_executions WHERE execution_id = :execution_id "
            "AND stabilize_tenant = :tenant AND status = 'NOT_STARTED' AND mutex_key = :key ORDER BY id",
            {"execution_id": execution_id, "tenant": self._tenant, "key": mutex_key},
        ).fetchall()
        return [str(row[0]) for row in rows]

    def expedite_stage_start(self, stage_id: str) -> bool:
        cursor = self._conn.execute(
            f"UPDATE {self._queue_table} AS q SET deliver_at = :now, version = version + 1 "
            "WHERE json_extract(payload, '$.stage_id') = :stage_id AND message_type = :type "
            "AND stabilize_tenant = :tenant AND julianday(deliver_at) > julianday(:now) "
            f"AND (locked_until IS NULL OR julianday(locked_until) < julianday(:now)) AND {_UNPROCESSED}",
            {
                "now": datetime.now(UTC).isoformat(),
                "stage_id": stage_id,
                "type": START_STAGE,
                "tenant": self._tenant,
                "key_prefix": owner_prefix(self._queue_table) or "",
            },
        )
        moved = int(cursor.rowcount or 0)
        if moved:
            self._due_in = 0.0
        return moved > 0

    def has_queued_stage_start(self, stage_id: str, *, except_message_id: str | None = None) -> bool:
        from stabilize.persistence.sqlite.transaction_ops import _queue_row_id

        row = self._conn.execute(
            f"SELECT 1 FROM {self._queue_table} AS q "
            "WHERE json_extract(payload, '$.stage_id') = :stage_id AND message_type = :type "
            "AND stabilize_tenant = :tenant AND attempts < :max_attempts "
            f"AND (:keep IS NULL OR id <> :keep) AND {_UNPROCESSED} LIMIT 1",
            {
                "stage_id": stage_id,
                "type": START_STAGE,
                "tenant": self._tenant,
                "max_attempts": int(getattr(self._queue, "max_attempts", 10) or 10),
                "keep": _queue_row_id(except_message_id),
                "key_prefix": owner_prefix(self._queue_table) or "",
            },
        ).fetchone()
        return row is not None
