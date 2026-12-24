"""Firing a multi-merge stage again for an upstream it has not fired for (WCP-8)."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import mutex_claim
from stabilize.dag.merge import LAST_OUTPUTS
from stabilize.dag.readiness import MM_FIRINGS, MM_TRIGGER, multi_merge_candidates
from stabilize.handlers.jump_to_stage.reset import reset_stage_for_retry, reset_tasks
from stabilize.handlers.reentry import kept_and_removed, stored
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import StartStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store.transaction import StoreTransaction

logger = logging.getLogger(__name__)


def rearm(handler: Any, txn: StoreTransaction, stage: StageExecution, upstreams: list[StageExecution]) -> bool:
    """Re-arm a completed multi-merge stage for its next upstream, inside *txn*. True if re-armed.

    Archives the firing that completed, then resets the row and its synthetic stages in place and releases
    the mutex, and every claim of the synthetic stages. A deferred choice stays decided. The status
    assignment is direct because VALID_TRANSITIONS has no edge out of SUCCEEDED; reset_stage_for_retry sets
    the same precedent.
    """
    candidates = multi_merge_candidates(stage, upstreams)
    if not candidates:
        return False
    execution = stage.execution

    firings = list(stage.context.get(MM_FIRINGS) or ())
    firings.append(
        {
            "trigger": stage.context.pop(MM_TRIGGER, None),
            "status": stage.status.name,
            "outputs": dict(stage.outputs or {}),
        }
    )
    stage.context[MM_FIRINGS] = firings
    stage.context[LAST_OUTPUTS] = {"outputs": dict(stage.outputs or {}), "readers": None}

    completed_with = stage.status
    stage.status = WorkflowStatus.NOT_STARTED
    stage.start_time = None
    stage.end_time = None
    stage.outputs = {}
    reset_tasks(stage, handler.task_registry)
    txn.discard_signals(execution.id, stage.ref_id)
    if stage.mutex_key:
        txn.release_claim(execution.id, mutex_claim(stage.mutex_key), stage.id)

    kept, removed = kept_and_removed(stored(handler.repository, execution.id), stage.id)
    for child in kept:
        child.execution = execution
        child_completed_with = child.status
        reset_stage_for_retry(child, task_registry=handler.task_registry)
        txn.release_claims(execution.id, child.id)
        txn.discard_signals(execution.id, child.ref_id)
        txn.store_stage(child)
        handler.record_stage_change(child, child_completed_with)
    for child in removed:
        txn.discard_signals(execution.id, child.ref_id)
        txn.remove_stage(child.id)
    stage.context.pop("_on_failure_planned", None)

    txn.store_stage(stage)
    handler.record_stage_change(stage, completed_with)
    txn.push_message(
        StartStage(
            execution_type=execution.type.value,
            execution_id=execution.id,
            stage_id=stage.id,
            triggering_upstream_ref_id=candidates[0],
        )
    )
    logger.info(
        "Multi-merge %s re-armed for upstream %s (%d firing(s) so far)",
        stage.name,
        candidates[0],
        len(firings),
    )
    return True
