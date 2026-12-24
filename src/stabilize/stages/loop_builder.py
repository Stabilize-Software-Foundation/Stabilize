"""Structured loop builder for WCP-21.

Provides builder methods for creating structured loop patterns
using the existing jump_to mechanism internally.

Usage:
    from stabilize.stages.loop_builder import LoopBuilder

    # While loop: check condition, then execute body, repeat
    stages = LoopBuilder.while_loop(
        condition="iteration_count < max_iterations",
        body_stages=[stage_a, stage_b],
        loop_ref_prefix="retry_loop",
    )

    # Repeat-until loop: execute body, then check condition
    stages = LoopBuilder.repeat_until(
        condition="tests_passed == True",
        body_stages=[stage_a, stage_b],
        loop_ref_prefix="test_loop",
    )
"""

from __future__ import annotations

from typing import Any

from stabilize.models.stage import StageExecution
from stabilize.models.task import TaskExecution


def _reaches(requisites: dict[str, set[str]], stage_ref: str, upstream_ref: str) -> bool:
    """Whether *stage_ref* is *upstream_ref* or depends on it."""
    seen: set[str] = set()
    pending = [stage_ref]
    while pending:
        ref = pending.pop()
        if ref == upstream_ref:
            return True
        if ref not in seen:
            seen.add(ref)
            pending.extend(requisites.get(ref, ()))
    return False


def _join_body(body_stages: list[StageExecution], first_ref: str, scope: str) -> set[str]:
    """Place the body behind *first_ref* and return the ref_ids the stage that closes the loop waits for.

    Requisites inside the body are kept and others are dropped. A stage that declares none inside the body
    follows the stage before it in the list, or *first_ref* when that stage depends on it.
    """
    refs = {body_stage.ref_id for body_stage in body_stages}
    requisites = {
        body_stage.ref_id: set(body_stage.requisite_stage_ref_ids) & (refs - {body_stage.ref_id})
        for body_stage in body_stages
    }
    previous = first_ref
    for body_stage in body_stages:
        ref = body_stage.ref_id
        if not requisites[ref]:
            requisites[ref] = {first_ref if _reaches(requisites, previous, ref) else previous}
        body_stage.requisite_stage_ref_ids = requisites[ref]
        body_stage.context["_loop_scope"] = scope
        previous = ref
    return {first_ref, *refs} - set().union(*requisites.values())


class LoopBuilder:
    """Builder for structured loop patterns using jump_to internally."""

    @staticmethod
    def while_loop(
        condition: str,
        body_stages: list[StageExecution],
        loop_ref_prefix: str = "loop",
        max_iterations: int = 100,
        context: dict[str, Any] | None = None,
    ) -> list[StageExecution]:
        """Create a while-loop pattern: check condition, then execute body.

        Creates stages:
        1. Condition check stage (evaluates condition, jumps back or continues)
        2. Body stages (user-provided)
        3. Loop-back stage (jumps back to condition check)

        Args:
            condition: Expression to evaluate (loop continues while True)
            body_stages: Stages to execute in each iteration. Requisites among them are kept; a stage
                without one follows the previous stage of the list
            loop_ref_prefix: Prefix for generated ref_ids
            max_iterations: Safety limit on loop iterations
            context: The loop's variables at the start, and again each time an enclosing loop enters it

        Returns:
            List of stages forming the loop structure
        """
        stages: list[StageExecution] = []

        # Condition check stage
        condition_ref = f"{loop_ref_prefix}_condition"
        condition_stage = StageExecution.create(
            type="noop",
            name=f"{loop_ref_prefix} condition check",
            ref_id=condition_ref,
            context={
                **(context or {}),
                "_loop_initial": dict(context or {}),
                "_loop_condition": condition,
                "_loop_max_iterations": max_iterations,
                "_loop_iteration": 0,
                "_loop_type": "while",
                "_loop_exit_ref_id": f"{loop_ref_prefix}_loopback",
                "_loop_scope": loop_ref_prefix,
                # Belt and braces: the loop bounds itself by _loop_iteration and
                # resets _jump_count on every jump, so this should never bind.
                "_max_jumps": max_iterations + 2,
            },
        )
        # The condition check task evaluates the expression and either
        # proceeds (to body) or skips (to exit)
        condition_stage.tasks = [
            TaskExecution.create(
                name="Loop Condition Check",
                implementing_class="LoopConditionTask",
                stage_start=True,
                stage_end=True,
            ),
        ]
        stages.append(condition_stage)

        last_refs = _join_body(body_stages, condition_ref, loop_ref_prefix)
        stages.extend(body_stages)

        # Loop-back stage: jumps back to condition check
        loopback_ref = f"{loop_ref_prefix}_loopback"
        loopback_stage = StageExecution.create(
            type="noop",
            name=f"{loop_ref_prefix} loop back",
            ref_id=loopback_ref,
            context={
                "_loop_target_ref_id": condition_ref,
                "_loop_max_iterations": max_iterations,
                "_loop_scope": loop_ref_prefix,
                "_max_jumps": max_iterations + 2,
            },
        )
        loopback_stage.requisite_stage_ref_ids = last_refs
        loopback_stage.tasks = [
            TaskExecution.create(
                name="Loop Back",
                implementing_class="LoopBackTask",
                stage_start=True,
                stage_end=True,
            ),
        ]
        stages.append(loopback_stage)

        return stages

    @staticmethod
    def repeat_until(
        condition: str,
        body_stages: list[StageExecution],
        loop_ref_prefix: str = "loop",
        max_iterations: int = 100,
        context: dict[str, Any] | None = None,
    ) -> list[StageExecution]:
        """Create a repeat-until pattern: execute body, then check condition.

        Creates stages:
        1. Body stages (user-provided)
        2. Condition check stage (evaluates condition, loops back or exits)

        Args:
            condition: Expression to evaluate (loop exits when True)
            body_stages: Stages to execute in each iteration. Requisites among them are kept; a stage
                without one follows the previous stage of the list
            loop_ref_prefix: Prefix for generated ref_ids
            max_iterations: Safety limit on loop iterations
            context: The loop's variables at the start, and again each time an enclosing loop enters it

        Returns:
            List of stages forming the loop structure
        """
        stages: list[StageExecution] = []

        # Entry marker (for jump-back target)
        entry_ref = f"{loop_ref_prefix}_entry"
        entry_stage = StageExecution.create(
            type="noop",
            name=f"{loop_ref_prefix} entry",
            ref_id=entry_ref,
            context={
                **(context or {}),
                "_loop_initial": dict(context or {}),
                "_loop_iteration": 0,
                "_loop_type": "repeat_until",
                "_loop_scope": loop_ref_prefix,
                "_max_jumps": max_iterations + 2,
            },
        )
        entry_stage.tasks = [
            TaskExecution.create(
                name="Loop Entry",
                implementing_class="LoopEntryTask",
                stage_start=True,
                stage_end=True,
            ),
        ]
        stages.append(entry_stage)

        last_refs = _join_body(body_stages, entry_ref, loop_ref_prefix)
        stages.extend(body_stages)

        # Condition check / loop-back stage
        condition_ref = f"{loop_ref_prefix}_condition"
        condition_stage = StageExecution.create(
            type="noop",
            name=f"{loop_ref_prefix} condition check",
            ref_id=condition_ref,
            context={
                "_loop_condition": condition,
                "_loop_max_iterations": max_iterations,
                "_loop_target_ref_id": entry_ref,
                "_loop_type": "repeat_until",
                "_loop_scope": loop_ref_prefix,
                "_max_jumps": max_iterations + 2,
            },
        )
        condition_stage.requisite_stage_ref_ids = last_refs
        condition_stage.tasks = [
            TaskExecution.create(
                name="Loop Condition Check",
                implementing_class="LoopConditionTask",
                stage_start=True,
                stage_end=True,
            ),
        ]
        stages.append(condition_stage)

        return stages
