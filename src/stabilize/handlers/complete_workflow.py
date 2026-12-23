"""CompleteWorkflowHandler - handles execution completion.

This handler determines the final execution status based on all
top-level stages and marks the execution as complete.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize import metrics
from stabilize.dag.concurrency import waits_for_slot
from stabilize.dag.milestone import held_by
from stabilize.dag.startable import IN_PROGRESS, by_ref_id, can_go_on, fires_again
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.deferred_choice import fail_member, lost_choices
from stabilize.models.failure import stage_error
from stabilize.models.status import CONTINUABLE_STATUSES, WorkflowStatus
from stabilize.queue.messages import (
    CancelStage,
    CompleteWorkflow,
    StartStage,
    StartWaitingWorkflows,
)

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import HandlerConfig

logger = logging.getLogger(__name__)

_WITHOUT_FAILURE = frozenset({WorkflowStatus.NOT_STARTED, WorkflowStatus.SUCCEEDED, WorkflowStatus.SKIPPED})


class CompleteWorkflowHandler(StabilizeHandler[CompleteWorkflow]):
    """Handler for CompleteWorkflow messages.

    Execution flow:
    1. Check if execution already complete
    2. Determine final status from top-level stages
    3. Update execution status
    4. Cancel any running stages if failed
    5. Start waiting executions if queue is enabled
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
        circuit_factory: WorkflowCircuitFactory | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder)
        self.circuit_factory = circuit_factory

    @property
    def message_type(self) -> type[CompleteWorkflow]:
        return CompleteWorkflow

    def handle(self, message: CompleteWorkflow) -> None:
        """Handle the CompleteWorkflow message.

        Retries on ConcurrencyError (optimistic lock failure) using
        configurable retry settings.
        """
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"completing workflow {message.execution_id}",
        )

    def _handle_with_retry(self, message: CompleteWorkflow) -> None:
        """Inner handle logic to be retried."""

        def on_execution(execution: Workflow) -> None:
            # Check if already complete
            if execution.status.is_complete:
                logger.debug(
                    "Execution %s already complete with status %s",
                    execution.id,
                    execution.status,
                )
                return

            if execution.status == WorkflowStatus.PAUSED and not execution.is_canceled:
                logger.info("Execution %s is PAUSED; completion waits for unpause", execution.id)
                return

            lost = [] if execution.is_canceled else lost_choices(execution.top_level_stages())
            for stage in lost:
                fail_member(stage)

            # Determine final status
            status = self._determine_final_status(execution, message)
            if status is None:
                # Not ready to complete - stages still running
                return

            end_time = self.current_time_millis()
            self.set_event_context(execution.id)

            # Collect running stages to cancel if not successful
            running_stages = []
            if status != WorkflowStatus.SUCCEEDED:
                running_stages = [s for s in execution.top_level_stages() if s.status in IN_PROGRESS]

            never_started: list[StageExecution] = []
            if status == WorkflowStatus.CANCELED and execution.is_canceled:
                never_started = [s for s in execution.stages if s.status == WorkflowStatus.NOT_STARTED]

            # Save pipeline_config_id before cleanup
            pipeline_config_id = execution.pipeline_config_id
            keep_waiting_pipelines = execution.keep_waiting_pipelines

            # Atomic: update execution status + cancel stages + start waiting workflows
            with self.repository.transaction(self.queue) as txn:
                execution.end_time = end_time
                self.claim_workflow_status(txn, execution, status)
                for stage in never_started:
                    self.set_stage_status(stage, WorkflowStatus.CANCELED)
                    stage.end_time = end_time
                    txn.store_stage(stage)
                for stage in lost:
                    txn.store_stage(stage)
                    self._record_lost_choice(stage)

                # Message deduplication
                if message.message_id:
                    txn.mark_message_processed(
                        message_id=message.message_id,
                        handler_type="CompleteWorkflow",
                        execution_id=message.execution_id,
                    )

                # Cancel any running stages if not successful
                for stage in running_stages:
                    txn.push_message(
                        CancelStage(
                            execution_type=message.execution_type,
                            execution_id=message.execution_id,
                            stage_id=stage.id,
                        )
                    )

                # Start waiting executions if configured
                if pipeline_config_id:
                    txn.push_message(
                        StartWaitingWorkflows(
                            pipeline_config_id=pipeline_config_id,
                            purge_queue=not keep_waiting_pipelines,
                        )
                    )

                self.record_workflow_end(execution, status)

            if execution.start_time is not None:
                metrics.histogram(
                    "workflow_duration_seconds",
                    (end_time - execution.start_time) / 1000.0,
                    application=execution.application,
                    status=status.name,
                )
            logger.info("Execution %s completed with status %s", execution.id, status)
            self._clear_circuits(execution)

            # Clean up memory references after workflow completes
            # This breaks circular references to help garbage collection
            execution.cleanup()

        self.with_execution(message, on_execution, self.repository.retrieve_to_complete)

    def _record_lost_choice(self, stage: StageExecution) -> None:
        logger.info("Deferred choice %s failed with its member %s", stage.deferred_choice_group, stage.name)
        if self.event_recorder:
            error = stage_error(stage.context) or "Unknown error"
            self.event_recorder.record_stage_failed(stage, error=error, source_handler="CompleteWorkflowHandler")

    def _clear_circuits(self, execution: Workflow) -> None:
        """Drop the circuit breakers of a completed workflow, stored ones included.

        A breaker is stored from its first failure on. The task that failed has a failure status, or a
        jump or a restart has reset it and raised its generation.
        """
        if self.circuit_factory is None:
            return
        failed = {
            task.implementing_class
            for stage in execution.stages
            for task in stage.tasks
            if task.generation or task.status not in _WITHOUT_FAILURE
        }
        try:
            self.circuit_factory.clear_workflow_circuits(execution.id, failed)
        except Exception:
            logger.warning("The circuit breaker state of workflow %s was not deleted", execution.id, exc_info=True)

    def _determine_final_status(
        self,
        execution: Workflow,
        message: CompleteWorkflow,
    ) -> WorkflowStatus | None:
        """Determine the final execution status.

        Returns None if execution is not ready to complete.
        """
        stages = execution.top_level_stages()
        statuses = [s.status for s in stages]

        known = by_ref_id(stages)
        due = [s for s in stages if fires_again(s, known)]

        # All succeeded/skipped/failed_continue -> SUCCEEDED
        if all(s in CONTINUABLE_STATUSES for s in statuses):
            if not due:
                return WorkflowStatus.SUCCEEDED
            if execution.is_canceled:
                return WorkflowStatus.CANCELED

        # Any TERMINAL -> TERMINAL
        if WorkflowStatus.TERMINAL in statuses:
            return WorkflowStatus.TERMINAL

        if due and not execution.is_canceled:
            self._fire_again(due, message)
            return None

        goes_on = can_go_on(stages)
        if WorkflowStatus.STOPPED in statuses and not goes_on:
            if self._should_override_success(execution):
                return WorkflowStatus.TERMINAL
            cut_short = execution.is_canceled and (due or WorkflowStatus.NOT_STARTED in statuses)
            if cut_short or WorkflowStatus.CANCELED in statuses:
                return WorkflowStatus.CANCELED
            return WorkflowStatus.SUCCEEDED

        active = [s for s in stages if s.status in IN_PROGRESS]
        held = held_by({s.ref_id for s in stages if s.status.is_halt}, stages)
        waiting = [s for s in stages if waits_for_slot(s) and s.ref_id not in held]
        if (active or waiting) and not execution.is_canceled:
            return None

        sibling_can_run = not execution.is_canceled and goes_on
        if (WorkflowStatus.CANCELED in statuses and not sibling_can_run) or (waiting and not active):
            return WorkflowStatus.CANCELED

        if active:
            logger.debug(
                "CompleteWorkflow for %s: %d stage(s) still active; their completion re-evaluates the workflow",
                execution.id,
                len(active),
            )
            return None

        retry_count = getattr(message, "retry_count", 0) or 0
        max_retries = self.handler_config.max_stage_wait_retries

        if retry_count >= max_retries:
            logger.error(
                "CompleteWorkflow for %s exceeded max retries (%d). Stages stuck in statuses: %s. Marking as TERMINAL.",
                execution.id,
                max_retries,
                statuses,
            )
            return WorkflowStatus.TERMINAL

        # Re-queue with incremented retry count
        logger.debug(
            "Re-queuing CompleteWorkflow for %s (retry %d/%d) - stages not complete. Statuses: %s",
            execution.id,
            retry_count + 1,
            max_retries,
            statuses,
        )
        # Create new message with incremented retry count
        new_message = CompleteWorkflow(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            retry_count=retry_count + 1,
        )
        self.push_marked(message, "CompleteWorkflow", (new_message, self.retry_delay))
        return None

    def _fire_again(self, due: list[StageExecution], message: CompleteWorkflow) -> None:
        """Start each completed multi-merge stage that has an upstream it has not fired for."""
        starts = [
            StartStage(execution_type=message.execution_type, execution_id=message.execution_id, stage_id=stage.id)
            for stage in due
        ]
        self.push_marked(message, "CompleteWorkflow", *starts)

    def _should_override_success(self, execution: Workflow) -> bool:
        """Check if success should be overridden to failure."""
        for stage in execution.stages:
            if stage.status == WorkflowStatus.STOPPED and stage.context.get("completeOtherBranchesThenFail"):
                return True
        return False
