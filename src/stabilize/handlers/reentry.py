"""The synthetic stages of a stage that is entered again by a jump, a restart or another firing.

They are kept and run again. The stages planned for a failure, and what is under them, are removed.
"""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore

ON_FAILURE_CHILD = "_on_failure_child"


def among(stages: Iterable[StageExecution]) -> Callable[[str], list[StageExecution]]:
    """The children of a stage id, looked up in *stages*."""
    children: dict[str | None, list[StageExecution]] = defaultdict(list)
    for stage in stages:
        children[stage.parent_stage_id].append(stage)
    return lambda stage_id: children.get(stage_id, [])


def stored(repository: WorkflowStore, execution_id: str) -> Callable[[str], list[StageExecution]]:
    """The children of a stage id, read from *repository*."""
    return lambda stage_id: repository.get_synthetic_stages(execution_id, stage_id) or []


def kept_and_removed(
    children_of: Callable[[str], list[StageExecution]], stage_id: str
) -> tuple[list[StageExecution], list[StageExecution]]:
    """The synthetic stages under *stage_id* at every depth: those that run again, and those that go."""
    kept: list[StageExecution] = []
    removed: list[StageExecution] = []
    pending = [(child, False) for child in children_of(stage_id)]
    while pending:
        stage, goes = pending.pop(0)
        goes = goes or bool(stage.context.get(ON_FAILURE_CHILD))
        (removed if goes else kept).append(stage)
        pending += [(child, goes) for child in children_of(stage.id)]
    return kept, removed
