"""Starting the stages that wait for a slot, a mutex or a milestone, after the transaction that freed them commits."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, NamedTuple

from stabilize.dag.concurrency import WAITING, group_of, lock_key
from stabilize.dag.milestone import MILESTONE_WAITERS, take_waiters
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store.transaction import StoreTransaction
    from stabilize.queue.messages import Message

logger = logging.getLogger(__name__)

SLOT = "slot"
MUTEX = "mutex"
MILESTONE = "milestone"


class Freed(NamedTuple):
    execution_type: str
    execution_id: str
    kind: str
    key: str
    limit: int


class OutsideDeliveryPushMixin:
    _pushed: bool

    if TYPE_CHECKING:

        def push_message(self, message: Message, delay: float = 0) -> None: ...

    def push_outside_delivery(self, message: Message) -> None:
        from stabilize.persistence.committed_marks import delivery_exempt

        pushed = self._pushed
        with delivery_exempt():
            self.push_message(message)
        self._pushed = pushed


def note_milestone(freed: set[Freed], stage: StageExecution) -> None:
    """Take the waiters of a milestone whose status changed off the row that is about to be written."""
    if MILESTONE_WAITERS not in stage.context or not stage.has_execution():
        return
    execution = stage.execution
    for waiter in take_waiters(stage):
        freed.add(Freed(execution.type.value, execution.id, MILESTONE, waiter, 0))


def note_stored(freed: set[Freed], stage: StageExecution) -> None:
    status = stage.status
    group = group_of(stage)
    ended = status.is_complete and status != WorkflowStatus.TERMINAL
    left_slot = ended or (status == WorkflowStatus.NOT_STARTED and WAITING not in stage.context)
    left_mutex = bool(stage.mutex_key) and status.is_complete and not status.is_halt
    if not ((group is not None and left_slot) or left_mutex) or not stage.has_execution():
        return
    execution = stage.execution
    if group is not None and left_slot:
        freed.add(Freed(execution.type.value, execution.id, SLOT, group[0], group[1]))
    if left_mutex:
        freed.add(Freed(execution.type.value, execution.id, MUTEX, str(stage.mutex_key), 1))


def wake_freed(store: Any, queue: Any, freed: set[Freed]) -> None:
    if not freed or queue is None:
        return
    for note in sorted(freed):
        try:
            with store.transaction(queue) as txn:
                if note.kind == SLOT:
                    _start_slot_waiters(txn, note)
                elif note.kind == MILESTONE:
                    txn.expedite_stage_start(note.key)
                else:
                    _expedite_mutex_waiters(txn, note)
        except Exception:
            logger.warning(
                "Could not wake the stages waiting for %s %r in workflow %s; each starts at its next re-check",
                note.kind,
                note.key,
                note.execution_id,
                exc_info=True,
            )


def _start_slot_waiters(txn: StoreTransaction, note: Freed) -> None:
    from stabilize.queue.messages import StartStage

    try:
        txn.lock_admission(lock_key(note.execution_id, note.key))
        status, canceled = txn.workflow_status(note.execution_id)
        if canceled or status is None or WorkflowStatus[status].is_complete:
            return
        free = note.limit - txn.count_slot_holders(note.execution_id, note.key)
        waiting = txn.waiting_stage_ids(note.execution_id, note.key, free) if free > 0 else []
    except NotImplementedError:
        return
    for stage_id in waiting:
        if txn.expedite_stage_start(stage_id) or txn.has_queued_stage_start(stage_id):
            continue
        txn.push_outside_delivery(
            StartStage(execution_type=note.execution_type, execution_id=note.execution_id, stage_id=stage_id)
        )


def _expedite_mutex_waiters(txn: StoreTransaction, note: Freed) -> None:
    for stage_id in txn.mutex_waiter_ids(note.execution_id, note.key):
        txn.expedite_stage_start(stage_id)
