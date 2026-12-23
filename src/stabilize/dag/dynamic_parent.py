"""The one upstream edge an instance added at run time does not wait on (WCP-15)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

MI_DYNAMIC = "_mi_dynamic"
MI_PARENT_REF = "_mi_parent_ref_id"


def is_open_dynamic_parent(stage: StageExecution, upstream: StageExecution) -> bool:
    """Whether `upstream` is the dynamic multi-instance parent `stage` was added to, started and not complete."""
    if stage.context.get(MI_DYNAMIC) is not True or stage.context.get(MI_PARENT_REF) != upstream.ref_id:
        return False
    return can_add_upstreams(upstream) and upstream.status != WorkflowStatus.NOT_STARTED


def can_add_upstreams(upstream: StageExecution) -> bool:
    """Whether `upstream` is a dynamic multi-instance parent that can still add instances to its join."""
    config = upstream.mi_config
    return config is not None and config.allow_dynamic and not upstream.status.is_complete
