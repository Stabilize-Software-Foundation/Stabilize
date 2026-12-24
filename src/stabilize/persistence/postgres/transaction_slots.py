"""The PostgreSQL transaction's concurrency-slot and mutex-wake statements."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import KEY, OCCUPYING_NAMES, WAITING
from stabilize.persistence.store.slot_wake import OutsideDeliveryPushMixin
from stabilize.queue.message_ids import owner_prefix

if TYPE_CHECKING:
    from stabilize.queue import Queue

START_STAGE = "StartStage"
_UNPROCESSED = (
    "NOT EXISTS (SELECT 1 FROM processed_messages AS p "
    "WHERE p.message_id = %(key_prefix)s::text || q.id::text AND p.stabilize_tenant = %(tenant)s)"
)


class PostgresSlotTransactionMixin(OutsideDeliveryPushMixin):
    _conn: Any
    _tenant: str
    _queue: Queue | None
    _due_in: float | None

    if TYPE_CHECKING:

        def _queue_table(self) -> str: ...

    def count_slot_holders(self, execution_id: str, key: str) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) AS n FROM stage_executions WHERE execution_id = %(execution_id)s "
                "AND stabilize_tenant = %(tenant)s AND status = ANY(%(statuses)s) "
                f"AND context ->> '{KEY}' = %(key)s",
                {
                    "execution_id": execution_id,
                    "tenant": self._tenant,
                    "statuses": list(OCCUPYING_NAMES),
                    "key": key,
                },
            )
            row = cur.fetchone()
        return int(row["n"]) if row else 0

    def waiting_stage_ids(self, execution_id: str, key: str, limit: int) -> list[str]:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM stage_executions WHERE execution_id = %(execution_id)s "
                "AND stabilize_tenant = %(tenant)s AND status = 'NOT_STARTED' "
                f"AND context ->> '{KEY}' = %(key)s AND context ->> '{WAITING}' IS NOT NULL "
                f"ORDER BY (context ->> '{WAITING}')::bigint, id LIMIT %(limit)s",
                {"execution_id": execution_id, "tenant": self._tenant, "key": key, "limit": int(limit)},
            )
            rows = cur.fetchall()
        return [str(row["id"]) for row in rows]

    def release_claim(self, execution_id: str, claim_key: str, stage_id: str) -> bool:
        with self._conn.cursor() as cur:
            cur.execute(
                "DELETE FROM stage_claims WHERE execution_id = %(execution_id)s AND claim_key = %(claim_key)s "
                "AND stage_id = %(stage_id)s AND stabilize_tenant = %(tenant)s",
                {"execution_id": execution_id, "claim_key": claim_key, "stage_id": stage_id, "tenant": self._tenant},
            )
            return bool(cur.rowcount)

    def mutex_waiter_ids(self, execution_id: str, mutex_key: str) -> list[str]:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM stage_executions WHERE execution_id = %(execution_id)s "
                "AND stabilize_tenant = %(tenant)s AND status = 'NOT_STARTED' AND mutex_key = %(key)s ORDER BY id",
                {"execution_id": execution_id, "tenant": self._tenant, "key": mutex_key},
            )
            rows = cur.fetchall()
        return [str(row["id"]) for row in rows]

    def expedite_stage_start(self, stage_id: str) -> bool:
        with self._conn.cursor() as cur:
            cur.execute(
                f"UPDATE {self._queue_table()} AS q SET deliver_at = NOW() "
                "WHERE payload ->> 'stage_id' = %(stage_id)s AND message_type = %(type)s "
                "AND stabilize_tenant = %(tenant)s AND deliver_at > NOW() "
                f"AND (locked_until IS NULL OR locked_until < NOW()) AND {_UNPROCESSED}",
                {
                    "stage_id": stage_id,
                    "type": START_STAGE,
                    "tenant": self._tenant,
                    "key_prefix": owner_prefix(self._queue_table()) or "",
                },
            )
            moved = int(cur.rowcount or 0)
        if moved:
            self._due_in = 0.0
        return moved > 0

    def has_queued_stage_start(self, stage_id: str, *, except_message_id: str | None = None) -> bool:
        from stabilize.persistence.postgres.transaction import _queue_row_id

        with self._conn.cursor() as cur:
            cur.execute(
                f"SELECT 1 AS queued FROM {self._queue_table()} AS q "
                "WHERE payload ->> 'stage_id' = %(stage_id)s AND message_type = %(type)s "
                "AND stabilize_tenant = %(tenant)s AND attempts < %(max_attempts)s "
                f"AND (%(keep)s::bigint IS NULL OR id <> %(keep)s::bigint) AND {_UNPROCESSED} LIMIT 1",
                {
                    "stage_id": stage_id,
                    "type": START_STAGE,
                    "tenant": self._tenant,
                    "max_attempts": int(getattr(self._queue, "max_attempts", 10)),
                    "keep": _queue_row_id(except_message_id),
                    "key_prefix": owner_prefix(self._queue_table()) or "",
                },
            )
            return cur.fetchone() is not None
