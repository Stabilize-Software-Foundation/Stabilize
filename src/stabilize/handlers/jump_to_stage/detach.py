"""Instances added at run time to a stage that a jump resets (WCP-15 inside a loop)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import WAITING
from stabilize.handlers.jump_to_stage.reset import reset_stage_to_skipped, reset_stage_to_succeeded
from stabilize.stages.dynamic_instance import DYNAMIC, PARENT_REF

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from stabilize.models.stage import StageExecution

DETACHED = "_mi_detached"
INSTANCE_JUMPS = "_mi_instance_jumps"


def added_to(stage: StageExecution, scope: set[str]) -> str | None:
    """The ref_id of the stage in *scope* that *stage* was added to at run time, or None."""
    if stage.context.get(DYNAMIC) is not True:
        return None
    parent = stage.context.get(PARENT_REF)
    return parent if isinstance(parent, str) and parent in scope else None


def detach(stage: StageExecution, end_time: int, issued_the_jump: bool = False) -> None:
    """Take *stage* out of the graph; one that is not complete ends SKIPPED, or SUCCEEDED when it issued the jump."""
    stage.requisite_stage_ref_ids = set()
    stage.context[DETACHED] = True
    stage.context.pop(WAITING, None)
    if stage.status.is_complete:
        return
    if issued_the_jump:
        reset_stage_to_succeeded(stage, end_time)
    else:
        reset_stage_to_skipped(stage, end_time)


def end_unfinished(stage: StageExecution, end_time: int) -> None:
    if not stage.status.is_complete:
        reset_stage_to_skipped(stage, end_time)


def forget(stage: StageExecution, refs: set[str]) -> None:
    stage.requisite_stage_ref_ids = set(stage.requisite_stage_ref_ids) - refs


def count_instance_jump(stage: StageExecution, count: int) -> None:
    stage.context[INSTANCE_JUMPS] = count


def in_turn(*steps: Callable[..., Any]) -> Callable[[StageExecution], None]:
    def mutate(stage: StageExecution) -> None:
        for step in steps:
            step(stage)

    return mutate


def detached_refs(stages: Iterable[StageExecution], scope: set[str]) -> set[str]:
    return {stage.ref_id for stage in stages if added_to(stage, scope) is not None}
