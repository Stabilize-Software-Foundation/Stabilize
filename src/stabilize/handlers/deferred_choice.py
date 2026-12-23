"""Settling a deferred choice when its members complete (claim mode on_complete)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from stabilize.dag.deferred_choice import ON_COMPLETE, claim_mode
from stabilize.dag.milestone import held_by
from stabilize.dag.readiness import PRUNED
from stabilize.models.status import CONTINUABLE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Container, Sequence

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore
    from stabilize.persistence.store.transaction import StoreTransaction

DEFERRED_CHOICE_FAILED = "_deferred_choice_failed"
FAILED_OWNER = "<failed>"
_CANNOT_WIN = frozenset({WorkflowStatus.SKIPPED, WorkflowStatus.CANCELED})
Outcome = Literal["winner", "loser", "failed_loser", "last_failed", "canceled"]


def settle_key(group: str) -> str:
    return f"choice:{group}"


def settle_row_key(group: str, stage_id: str) -> str:
    return f"{settle_key(group)}:{stage_id}"


def settle_lock(execution_id: str, group: str) -> str:
    return f"choice\x1f{execution_id}\x1f{group}"


def settles_on_complete(stage: StageExecution) -> bool:
    return bool(stage.deferred_choice_group) and stage.parent_stage_id is None and claim_mode(stage) == ON_COMPLETE


def other_members(repository: WorkflowStore, execution_id: str, stage: StageExecution) -> list[StageExecution]:
    """The other members of the choice; current when read in a transaction that holds the group's lock."""
    group = stage.deferred_choice_group or ""
    members = repository.retrieve_sharing(execution_id, "deferred_choice_group", group, WorkflowStatus)
    return [member for member in members if member.id != stage.id and member.parent_stage_id is None]


def last_failure(members: Sequence[StageExecution], held: Container[str] = ()) -> StageExecution | None:
    """The member that failed last, once each of *members* is skipped, canceled or a *held* one that cannot start."""
    if not all(
        m.status in _CANNOT_WIN or (m.status == WorkflowStatus.NOT_STARTED and m.ref_id in held) for m in members
    ):
        return None
    failed = [m for m in members if m.status == WorkflowStatus.SKIPPED and m.context.get(DEFERRED_CHOICE_FAILED)]
    return max(failed, key=lambda m: m.end_time or 0, default=None)


def lost_choices(stages: Sequence[StageExecution]) -> list[StageExecution]:
    """The last failed member of each choice that settles on completion and that no member can win any more."""
    groups: dict[str, list[StageExecution]] = defaultdict(list)
    for stage in stages:
        if settles_on_complete(stage):
            groups[stage.deferred_choice_group or ""].append(stage)
    if not groups:
        return []
    held = held_by({stage.ref_id for stage in stages if stage.status.is_halt}, stages)
    return [failed for members in groups.values() if (failed := last_failure(members, held)) is not None]


def fail_member(stage: StageExecution) -> None:
    """End a pruned member as the failure of its choice; the assignment is direct, no transition leaves SKIPPED."""
    stage.context.pop(PRUNED, None)
    stage.context.pop(DEFERRED_CHOICE_FAILED, None)
    stage.status = WorkflowStatus.TERMINAL


def failure_left_by(
    txn: StoreTransaction, repository: WorkflowStore, execution_id: str, skipped: StageExecution
) -> StageExecution | None:
    """The member that fails its choice when *skipped* was the last one that could win it, already ended TERMINAL.

    Takes the group's lock, so it must be the transaction's first statement.
    """
    txn.lock_admission(settle_lock(execution_id, skipped.deferred_choice_group or ""))
    found = last_failure(other_members(repository, execution_id, skipped))
    if found is None:
        return None
    failed = repository.retrieve_stage(found.id)
    fail_member(failed)
    return failed


def record_settle_row(txn: StoreTransaction, execution_id: str, stage: StageExecution) -> None:
    """Record that *stage* has settled (completed, skipped or cancelled) its deferred choice."""
    if stage.deferred_choice_group:
        txn.acquire_claim(execution_id, settle_row_key(stage.deferred_choice_group, stage.id), stage.id)


@dataclass
class Settlement:
    outcome: Outcome
    live_siblings: list[StageExecution] = field(default_factory=list)


def settle(
    txn: StoreTransaction,
    repository: WorkflowStore,
    stage: StageExecution,
    status: WorkflowStatus,
    execution: Workflow,
) -> Settlement:
    """Decide this member's fate under the group's lock; the lock must be the transaction's first statement."""
    group = stage.deferred_choice_group or ""
    key = settle_key(group)
    txn.lock_admission(settle_lock(execution.id, group))
    others = other_members(repository, execution.id, stage)
    txn.acquire_claim(execution.id, settle_row_key(group, stage.id), stage.id)
    owner = txn.claim_owner(execution.id, key)
    if owner == FAILED_OWNER:
        txn.release_claims(execution.id, FAILED_OWNER)
        owner = None
    if owner == stage.id:
        return Settlement("winner", [m for m in others if not m.status.is_complete])
    if owner is not None:
        return Settlement("loser")
    if status in CONTINUABLE_STATUSES:
        txn.acquire_claim(execution.id, key, stage.id)
        return Settlement("winner", [m for m in others if not m.status.is_complete])
    if status == WorkflowStatus.CANCELED and (execution.is_canceled or execution.status.is_complete):
        return Settlement("canceled")
    return Settlement("last_failed" if all(m.status.is_complete for m in others) else "failed_loser")
