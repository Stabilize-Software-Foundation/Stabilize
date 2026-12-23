from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, Any

from stabilize.dag.readiness import MM_CONSUMED, MM_TRIGGER
from stabilize.dag.startable import JUMP_BYPASS
from stabilize.handlers.jump_to_stage.reset import keeping_upstreams, reset_stage_for_retry
from stabilize.handlers.start_stage.planner import HYDRATED_KEYS
from stabilize.models.stage import JoinType
from stabilize.models.status import ACTIVE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution
    from stabilize.queue.messages import JumpToStage
    from stabilize.tasks.registry import TaskRegistry


def _is_running_for_another(stage: StageExecution, message: JumpToStage) -> bool:
    return (
        stage.id != message.stage_id
        and stage.status in ACTIVE_STATUSES
        and stage.status != WorkflowStatus.NOT_STARTED
    )


def apply_jump_to_target(
    stage: StageExecution,
    *,
    message: JumpToStage,
    jump_count: int,
    history: list[dict[str, Any]],
    passed: AbstractSet[str] = frozenset(),
    task_registry: TaskRegistry | None = None,
) -> None:
    """Reset the target of a jump; *passed* holds the source and the stages a forward jump skips."""
    interrupted = {stage.context.get(MM_TRIGGER)} if _is_running_for_another(stage, message) else set()
    reset = partial(reset_stage_for_retry, task_registry=task_registry)
    keeping_upstreams(reset, stage.requisite_stage_ref_ids - interrupted)(stage)
    if stage.join_type == JoinType.MULTI_MERGE:
        consumed = {*(stage.context.get(MM_CONSUMED) or ()), *(stage.requisite_stage_ref_ids & passed)}
        stage.context[MM_CONSUMED] = sorted(consumed)
    if message.jump_context:
        stage.context.update(message.jump_context)
        hydrated = stage.context.get(HYDRATED_KEYS)
        if isinstance(hydrated, list):
            stage.context[HYDRATED_KEYS] = [key for key in hydrated if key not in message.jump_context]
    if message.jump_outputs:
        stage.context["_jump_outputs"] = message.jump_outputs
    stage.context[JUMP_BYPASS] = True
    stage.context["_jump_count"] = jump_count
    stage.context["_jump_history"] = list(history)
