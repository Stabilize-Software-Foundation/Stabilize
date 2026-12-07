"""Admission of a stage into its concurrency group, inside the transaction that claims the stage."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import WAITING, group_of, lock_key
from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import StartStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store.transaction import StoreTransaction

logger = logging.getLogger("stabilize.handlers.start_stage.handler")

_UNSUPPORTED_WARNED: set[str] = set()


def admit(handler: Any, txn: StoreTransaction, stage: StageExecution, message: StartStage) -> bool:
    group = group_of(stage)
    if group is None:
        return True
    key, limit = group
    try:
        txn.lock_admission(lock_key(message.execution_id, key))
        holders = txn.count_slot_holders(message.execution_id, key)
    except NotImplementedError:
        name = type(txn).__name__
        if name not in _UNSUPPORTED_WARNED:
            _UNSUPPORTED_WARNED.add(name)
            logger.warning("%s cannot count stage slots: concurrency_limit is not enforced on this store", name)
        return True
    if holders < limit:
        return True
    _park(handler, txn, stage, message, key, limit)
    return False


def _park(
    handler: Any, txn: StoreTransaction, stage: StageExecution, message: StartStage, key: str, limit: int
) -> None:
    now = handler.current_time_millis()
    stage.status = WorkflowStatus.NOT_STARTED
    stage.start_time = None
    stage.context.pop(CLAIM_MESSAGE, None)
    since = stage.context.get(WAITING)
    if not isinstance(since, int) or isinstance(since, bool):
        since = now
        stage.context[WAITING] = since
        txn.store_stage(stage, expected_phase=WorkflowStatus.NOT_STARTED.name)
    handler.mark_in(txn, message, "StartStage")
    if not txn.has_queued_stage_start(stage.id, except_message_id=message.message_id):
        txn.push_message(
            StartStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=message.stage_id,
                retry_count=getattr(message, "retry_count", 0) or 0,
            ),
            recheck_delay(handler, (now - since) / 1000.0),
        )
    logger.debug("Stage %s waits for a slot of %r (limit %d)", stage.name, key, limit)


def recheck_delay(handler: Any, waited_seconds: float) -> float:
    base = float(handler.retry_delay.total_seconds())
    longest = float(handler.handler_config.stage_slot_recheck_max_seconds)
    return max(0.001, min(longest, max(base, waited_seconds)))


def leave_slot_queue(txn: StoreTransaction, stage: StageExecution) -> None:
    if stage.context.pop(WAITING, None) is not None:
        txn.store_stage(stage, expected_phase=WorkflowStatus.NOT_STARTED.name)
