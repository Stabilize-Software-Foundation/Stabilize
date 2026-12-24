"""Whether a StartStage message would act on a stage, and whether a workflow can go on, from the stages alone."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.milestone import Gate, gate_of, held_by, is_failing, is_gated
from stabilize.dag.readiness import PredicatePhase, evaluate_readiness, multi_merge_candidates
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from stabilize.models.stage import StageExecution

JUMP_BYPASS = "_jump_bypass"
IN_PROGRESS = frozenset(
    {WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.BUFFERED}
)
_FIRED = frozenset({WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED_CONTINUE})


def by_ref_id(stages: Iterable[StageExecution]) -> dict[str, StageExecution]:
    return {stage.ref_id: stage for stage in stages}


def fires_again(stage: StageExecution, known: Mapping[str, StageExecution]) -> bool:
    """True for a multi-merge stage that has completed and has a completed upstream it has not fired for."""
    if stage.join_type != JoinType.MULTI_MERGE or stage.status not in _FIRED:
        return False
    upstreams = [known[ref_id] for ref_id in stage.requisite_stage_ref_ids if ref_id in known]
    return bool(multi_merge_candidates(stage, upstreams))


def start_would_act(stage: StageExecution, known: Mapping[str, StageExecution]) -> bool:
    """True when StartStage would start, prune or end *stage* now instead of waiting for an upstream."""
    if stage.status != WorkflowStatus.NOT_STARTED:
        return False
    upstreams = [known.get(ref_id) for ref_id in stage.requisite_stage_ref_ids]
    if any(upstream is None for upstream in upstreams):
        return False
    result = evaluate_readiness(stage, upstreams, jump_bypass=bool(stage.context.get(JUMP_BYPASS)))
    if result.phase == PredicatePhase.SKIP:
        return not result.failed_upstream_ids
    return result.phase in (PredicatePhase.READY, PredicatePhase.PRUNE)


def has_begun(stage: StageExecution, known: Mapping[str, StageExecution]) -> bool:
    """True when *stage* has started, or when a message that starts or skips it can be on its way."""
    return stage.status != WorkflowStatus.NOT_STARTED or start_would_act(stage, known)


def can_go_on(stages: Sequence[StageExecution]) -> bool:
    """True when one of *stages* is in progress, or a StartStage message would act on one."""
    known = by_ref_id(stages)
    return any(stage.status in IN_PROGRESS or start_would_act(stage, known) for stage in stages)


def is_dead_end(ref_id: str, stages: Sequence[StageExecution]) -> bool:
    """True when the stage cannot start because another one halted, and nothing else in *stages* can go on."""
    known = by_ref_id(stages)
    halted = {stage.ref_id for stage in stages if stage.status.is_halt}
    if ref_id not in held_by(halted, stages) or can_go_on(stages):
        return False
    return not any(fires_again(stage, known) for stage in stages)


def fails_at_its_gates(stages: Sequence[StageExecution]) -> bool:
    """True when the workflow is about to fail and none but stages that wait for a milestone are left to run."""
    if not is_failing(stages):
        return False
    known = by_ref_id(stages)
    return not any(
        stage.status in IN_PROGRESS
        or fires_again(stage, known)
        or (start_would_act(stage, known) and not (is_gated(stage) and gate_of(stage, stages)[0] == Gate.WAIT))
        for stage in stages
    )
