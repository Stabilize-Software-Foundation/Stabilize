"""Condition-checking methods for StartStageHandler.

These methods determine whether a stage should be skipped, expired,
blocked, or claimed by a deferred choice.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.expressions import ExpressionError, evaluate_expression
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue

logger = logging.getLogger(__name__)


def _has_decided(member: StageExecution) -> bool:
    if member.status in (WorkflowStatus.NOT_STARTED, WorkflowStatus.SKIPPED):
        return False
    return member.start_time is not None or not member.status.is_complete


class StartStageConditionsMixin:
    """Mixin providing condition-check methods used by StartStageHandler."""

    if TYPE_CHECKING:
        repository: WorkflowStore
        queue: Queue

        def current_time_millis(self) -> int: ...

        def _hydrated_context(self, stage: StageExecution) -> dict[str, Any]: ...

    def _should_skip(self, stage: StageExecution) -> bool:
        """Check if stage should be skipped.

        Checks the 'stageEnabled' context for conditional execution.
        """
        stage_enabled = stage.context.get("stageEnabled")
        if stage_enabled is None:
            return False

        if isinstance(stage_enabled, bool):
            return not stage_enabled

        if isinstance(stage_enabled, dict):
            expr_type = stage_enabled.get("type")
            if expr_type == "expression":
                expression = stage_enabled.get("expression", "true")
                if isinstance(expression, str):
                    eval_context = self._hydrated_context(stage)
                    try:
                        for s in stage.execution.stages:
                            if s.ref_id != stage.ref_id and s.outputs:
                                eval_context[s.ref_id] = s.outputs
                        result = evaluate_expression(expression, eval_context)
                        return not bool(result)
                    except ExpressionError:
                        logger.warning(
                            "Failed to evaluate stageEnabled expression '%s' for stage %s, not skipping",
                            expression,
                            stage.name,
                        )
                        return False

        return False

    def _is_after_start_time_expiry(self, stage: StageExecution) -> bool:
        """Check if current time is past start time expiry."""
        if stage.start_time_expiry is None:
            return False
        return self.current_time_millis() > stage.start_time_expiry

    def _is_deferred_choice_claimed(self, stage: StageExecution) -> bool:
        """Check if a sibling in the deferred choice group already started (WCP-16).

        Queries ALL stages of the execution to find siblings in the same group.
        Returns True if any sibling was started. A sibling that was skipped, or
        that ended without a start time, has not decided the choice.

        CONCURRENCY NOTE: This method performs a read-then-check which is inherently
        non-atomic. The caller MUST use store_stage(stage, expected_phase="NOT_STARTED")
        when transitioning the stage to RUNNING to atomically claim the deferred choice.
        If the atomic store fails (ConcurrencyError), another stage in the group has
        already claimed it.
        """
        if not stage.deferred_choice_group:
            return False

        all_stages = self.repository.retrieve(stage.execution.id).stages
        for s in all_stages:
            if s.id == stage.id:
                continue
            if s.deferred_choice_group == stage.deferred_choice_group and _has_decided(s):
                return True
        return False

    def _is_mutex_blocked(self, stage: StageExecution) -> bool:
        """Check if another stage with the same mutex_key is RUNNING (WCP-17,39,40).

        Queries ALL stages of the execution for mutual exclusion.

        CONCURRENCY NOTE: This method performs a read-then-check which is inherently
        non-atomic. The caller MUST use store_stage(stage, expected_phase="NOT_STARTED")
        when transitioning the stage to RUNNING to atomically acquire the mutex.
        If the atomic store fails (ConcurrencyError), another stage with the same
        mutex_key has already acquired it, and this stage should retry later.
        """
        if not stage.mutex_key:
            return False

        all_stages = self.repository.retrieve(stage.execution.id).stages
        for s in all_stages:
            if s.id == stage.id:
                continue
            if s.mutex_key == stage.mutex_key and s.status == WorkflowStatus.RUNNING:
                return True
        return False
