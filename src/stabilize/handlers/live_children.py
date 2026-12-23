"""The synthetic stages that must not outlive the parent that ended."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.models.stage.enums import SyntheticStageOwner
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CancelStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.queue.messages import StageLevel

_ACTIVE = frozenset({WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.BUFFERED})


def cancel_messages(parent: StageExecution, message: StageLevel) -> list[CancelStage]:
    """One CancelStage for each child of *parent* that must not run on.

    These are the active children and the before-stages that were asked to start. Of a canceled parent
    they are all children that have not completed.
    """
    canceled = parent.status == WorkflowStatus.CANCELED
    return [
        CancelStage(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            stage_id=child.id,
        )
        for child in parent.synthetic_stages()
        if child.status in _ACTIVE or _asked_to_start(child) or (canceled and not child.status.is_complete)
    ]


def _asked_to_start(child: StageExecution) -> bool:
    return (
        child.status == WorkflowStatus.NOT_STARTED
        and child.synthetic_stage_owner == SyntheticStageOwner.STAGE_BEFORE
        and child.is_initial()
    )
