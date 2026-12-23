"""Whether a StartStage message would act on a stage, given the stages of its workflow."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.readiness import PredicatePhase, evaluate_readiness, multi_merge_candidates
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from stabilize.models.stage import StageExecution

JUMP_BYPASS = "_jump_bypass"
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
