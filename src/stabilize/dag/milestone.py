"""Milestone gates (WCP-18): what a gated stage waits for, and which gates can never open."""

from __future__ import annotations

from collections import defaultdict, deque
from enum import Enum
from typing import TYPE_CHECKING

from stabilize.dag.readiness import is_dead_edge
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from stabilize.models.stage import StageExecution

MILESTONE_WAITERS = "_milestone_waiters"


class Gate(Enum):
    OPEN = "open"
    WAIT = "wait"
    PASSED = "passed"
    MISSING = "missing"
    DEADLOCK = "deadlock"


def is_gated(stage: StageExecution) -> bool:
    return bool(stage.milestone_ref_id) and bool(stage.milestone_status)


def required_status(stage: StageExecution) -> WorkflowStatus:
    name = stage.milestone_status or ""
    status = WorkflowStatus.__members__.get(name)
    if status is None:
        raise ValueError(
            f"stage {stage.ref_id!r}: milestone_status {name!r} is not a status; "
            f"it must be one of {', '.join(WorkflowStatus.__members__)}"
        )
    return status


def gate_of(stage: StageExecution, stages: Sequence[StageExecution]) -> tuple[Gate, StageExecution | None]:
    """The state of the milestone gate in front of *stage*, and the milestone stage it reads.

    While the workflow is about to fail, no gate in front of a stage without a parent counts as passed.
    """
    required = required_status(stage)
    milestone = next((s for s in stages if s.ref_id == stage.milestone_ref_id), None)
    if milestone is None:
        return Gate.MISSING, None
    if milestone.status == required:
        return Gate.OPEN, milestone
    if stage.parent_stage_id is None and is_failing(stages):
        return Gate.WAIT, milestone
    if milestone.status.is_complete or required == WorkflowStatus.NOT_STARTED:
        return Gate.PASSED, milestone
    if milestone.ref_id in held_by({stage.ref_id}, stages) or (required.is_complete and _is_child(stage, milestone)):
        return Gate.DEADLOCK, milestone
    halted = {s.ref_id for s in stages if s.status.is_halt}
    if milestone.status == WorkflowStatus.NOT_STARTED and halted and milestone.ref_id in held_by(halted, stages):
        return Gate.PASSED, milestone
    return Gate.WAIT, milestone


def is_failing(stages: Sequence[StageExecution]) -> bool:
    """True when a stage without a parent is TERMINAL, which ends the workflow as TERMINAL."""
    return any(stage.status == WorkflowStatus.TERMINAL and stage.parent_stage_id is None for stage in stages)


def held_by(seeds: set[str], stages: Sequence[StageExecution]) -> set[str]:
    """The seeds, and every NOT_STARTED stage that cannot start while no seed completes."""
    known = {stage.ref_id: stage for stage in stages}
    dependents: dict[str, list[StageExecution]] = defaultdict(list)
    for stage in stages:
        if stage.status != WorkflowStatus.NOT_STARTED:
            continue
        for ref_id in stage.requisite_stage_ref_ids:
            dependents[ref_id].append(stage)
        if _waits_on_milestone(stage):
            dependents[str(stage.milestone_ref_id)].append(stage)
    held = set(seeds)
    pending = deque(seeds)
    while pending:
        for stage in dependents.get(pending.popleft(), ()):
            if stage.ref_id not in held and _cannot_start(stage, held, known):
                held.add(stage.ref_id)
                pending.append(stage.ref_id)
    return held


def validate_milestones(stages: Sequence[StageExecution]) -> None:
    """Refuse an unknown milestone status, and a milestone that cannot be reached before the stage it gates."""
    for stage in stages:
        if not is_gated(stage) or required_status(stage) == WorkflowStatus.NOT_STARTED:
            continue
        if stage.milestone_ref_id in held_by({stage.ref_id}, stages):
            raise ValueError(
                f"stage {stage.ref_id!r} waits for milestone {stage.milestone_ref_id!r} to be "
                f"{stage.milestone_status}, and that stage cannot start before {stage.ref_id!r}"
            )


def register_waiter(milestone: StageExecution, stage_id: str) -> bool:
    """Record on *milestone* that a stage waits for its next status; False when it is recorded already."""
    waiters = dict(milestone.context.get(MILESTONE_WAITERS) or {})
    if waiters.get(stage_id) == milestone.status.name:
        return False
    waiters[stage_id] = milestone.status.name
    milestone.context[MILESTONE_WAITERS] = waiters
    return True


def take_waiters(stage: StageExecution) -> list[str]:
    """Remove and return the stages that wait for a status other than the one they recorded."""
    waiters = stage.context.get(MILESTONE_WAITERS)
    if not isinstance(waiters, dict):
        return []
    due = sorted(stage_id for stage_id, seen in waiters.items() if seen != stage.status.name)
    kept = {stage_id: seen for stage_id, seen in waiters.items() if seen == stage.status.name}
    if kept:
        stage.context[MILESTONE_WAITERS] = kept
    else:
        stage.context.pop(MILESTONE_WAITERS, None)
    return due


def _waits_on_milestone(stage: StageExecution) -> bool:
    return is_gated(stage) and stage.milestone_status != WorkflowStatus.NOT_STARTED.name


def _cannot_start(stage: StageExecution, held: set[str], known: Mapping[str, StageExecution]) -> bool:
    if _waits_on_milestone(stage) and stage.milestone_ref_id in held:
        return True
    upstreams = [known[ref_id] for ref_id in stage.requisite_stage_ref_ids if ref_id in known]
    live = [upstream.ref_id for upstream in upstreams if not is_dead_edge(stage, upstream)]
    stuck = sum(ref_id in held for ref_id in live)
    if not stuck:
        return False
    if stage.join_type == JoinType.OR:
        activated = stage.context.get("_activated_branches")
        return activated is None or any(ref_id in held for ref_id in live if ref_id in activated)
    if stage.join_type == JoinType.AND or (stage.join_type == JoinType.N_OF_M and stage.join_threshold <= 0):
        return True
    needed = stage.join_threshold if stage.join_type == JoinType.N_OF_M else 1
    return len(live) - stuck < needed


def _is_child(stage: StageExecution, milestone: StageExecution) -> bool:
    return stage.parent_stage_id is not None and stage.parent_stage_id == milestone.id
