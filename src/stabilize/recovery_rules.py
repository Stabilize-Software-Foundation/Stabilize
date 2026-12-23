"""Stage-level rules recovery uses to decide what to re-queue."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.dag.startable import by_ref_id, start_would_act
from stabilize.models.stage.enums import SyntheticStageOwner
from stabilize.models.stage.stage import CLAIM_MESSAGE, PLANNING_FAILED
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow

logger = logging.getLogger("stabilize.recovery")


def has_started(stage: StageExecution) -> bool:
    """Check if a stage has actually started execution.

    A stage may be in NOT_STARTED status but have a start_time,
    indicating it was being processed when the crash occurred.

    Args:
        stage: The stage to check

    Returns:
        True if stage has evidence of starting
    """
    if stage.start_time is not None:
        return True

    # Check if any tasks have started
    return any(task.start_time is not None for task in stage.tasks)


def can_start(stage: StageExecution, workflow: Workflow) -> bool:
    """Check if StartStage would act on this NOT_STARTED stage now.

    The upstreams are judged by the readiness rule of the stage's join type, the
    rule StartStage itself applies. A synthetic stage also needs its parent:
    a before-stage a RUNNING parent, an after-stage a parent whose own work ended.

    Args:
        stage: The stage to check
        workflow: The full workflow containing all stages

    Returns:
        True if stage dependencies are met
    """
    known = by_ref_id(workflow.stages)
    unknown = sorted(ref_id for ref_id in stage.requisite_stage_ref_ids if ref_id not in known)
    if unknown:
        logger.error(
            "Stage %s depends on unknown stage %s — possible workflow definition error",
            stage.ref_id,
            ", ".join(unknown),
        )
        return False
    return _parent_is_due(stage, workflow) and start_would_act(stage, known)


def _parent_is_due(stage: StageExecution, workflow: Workflow) -> bool:
    if stage.parent_stage_id is None:
        return True
    parent = next((s for s in workflow.stages if s.id == stage.parent_stage_id), None)
    if parent is None:
        return True
    if parent.status != WorkflowStatus.RUNNING or CLAIM_MESSAGE in parent.context:
        return False
    if stage.synthetic_stage_owner != SyntheticStageOwner.STAGE_AFTER:
        return True
    return core_ended_in_failure(parent) or all(status.is_complete for status in _core_statuses(parent))


def _core_statuses(stage: StageExecution) -> list[WorkflowStatus]:
    return [*(before.status for before in stage.before_stages()), *(task.status for task in stage.tasks)]


def core_ended_in_failure(stage: StageExecution) -> bool:
    """Whether planning, a before-stage or a task of *stage* halted, so none of its remaining tasks may start."""
    if stage.context.get(PLANNING_FAILED):
        return True
    return any(status.is_halt for status in _core_statuses(stage))
