"""Tasks implementing structured loops (WCP-21).

``LoopBuilder`` emits stages referencing these two tasks by name. Both drive the
existing ``jump_to`` mechanism rather than introducing a second control-flow
path, so the jump handler is unchanged.

Iteration is bounded by ``_loop_max_iterations`` rather than the engine's
generic jump budget: both tasks reset ``_jump_count`` on every jump they issue,
because exhausting the jump budget marks the stage TERMINAL and fails the
workflow, which is not how a loop should end.

Loop state travels in two directions. The condition (or, for repeat-until, the
entry) publishes the loop's variables as outputs so the body hydrates from them;
the loop-back carries them in its jump context, because the condition sits
upstream of the body and cannot otherwise observe what the body produced.

Each loop has its own counter. The stage a loop jumps back to publishes
``_loop_iterations`` with one entry, its own ref_id, and the ancestor merge joins
the entries of nested loops. The stage that closes a loop reads the entry of the
stage it jumps to. ``_loop_iteration`` is published as well, for stages stored or
executed by a release that knows only that key.
"""

from __future__ import annotations

import ast
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from stabilize.expressions import ExpressionError, evaluate_expression
from stabilize.models.stage.engine_keys import LOOP_ITERATIONS
from stabilize.tasks.interface import Task
from stabilize.tasks.result import TaskResult

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

_LITERALS = {"True", "False", "None", "true", "false", "null", "none"}

LOOP_CONDITION = "_loop_condition"
LOOP_MAX_ITERATIONS = "_loop_max_iterations"
LOOP_ITERATION = "_loop_iteration"
LOOP_INITIAL = "_loop_initial"
LOOP_TYPE = "_loop_type"
LOOP_TARGET = "_loop_target_ref_id"
LOOP_EXIT_REF = "_loop_exit_ref_id"
LOOP_EXIT = "_loop_exit"
LOOP_NONCE = "_loop_token"
LOOP_EXHAUSTED = "_loop_exhausted"
JUMP_COUNT = "_jump_count"

DEFAULT_MAX_ITERATIONS = 100


def _identifiers(expression: str) -> set[str]:
    """Names an expression reads, excluding literals."""
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError:
        return set()
    return {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)} - _LITERALS


def _evaluation_context(stage_context: dict[str, Any], iteration: int) -> dict[str, Any]:
    """Stage context plus the aliases the documented conditions use."""
    context = dict(stage_context)
    maximum = context.get(LOOP_MAX_ITERATIONS, DEFAULT_MAX_ITERATIONS)
    context["loop_iteration"] = iteration
    context.setdefault("iteration_count", iteration)
    context.setdefault("iteration", iteration)
    context.setdefault("max_iterations", maximum)
    return context


def _own_iteration(context: dict[str, Any]) -> int:
    """The count of the pass a loop's first stage starts; 0 unless the loop's own jump started it."""
    if not context.get(LOOP_NONCE):
        return 0
    return int(context.get(LOOP_ITERATION, 0) or 0)


def _iteration_of(context: dict[str, Any], loop_ref: str) -> int:
    """The count that the stage *loop_ref* published for the pass in progress."""
    published = context.get(LOOP_ITERATIONS)
    if isinstance(published, dict) and loop_ref in published:
        return int(published[loop_ref] or 0)
    return int(context.get(LOOP_ITERATION, 0) or 0)


def _at_pass_start(stage: StageExecution) -> dict[str, Any]:
    """The context of a loop's first stage; an entry from outside the loop restores its declared variables."""
    initial = stage.context.get(LOOP_INITIAL)
    if stage.context.get(LOOP_NONCE) or not isinstance(initial, dict):
        return stage.context
    return {**stage.context, **initial}


def _exit_ref(stage: StageExecution) -> str:
    explicit = stage.context.get(LOOP_EXIT_REF)
    if explicit:
        return str(explicit)
    return stage.ref_id.removesuffix("_condition") + "_loopback"


def _loop_variables(context: dict[str, Any]) -> dict[str, Any]:
    """User-visible state to thread back to the condition on a loop-back.

    The condition stage sits upstream of the body, so the body's outputs can
    never reach it through the normal ancestor merge. The jump has to carry
    them. Internal bookkeeping (leading underscore) is excluded.
    """
    return {key: value for key, value in context.items() if not key.startswith("_")}


def _pass_outputs(ref_id: str, context: dict[str, Any], iteration: int) -> dict[str, Any]:
    """What the first stage of a loop publishes for the pass *iteration*."""
    return {
        **_loop_variables(context),
        LOOP_ITERATION: iteration,
        LOOP_ITERATIONS: {ref_id: iteration},
        "loop_iteration": iteration,
    }


class LoopConditionTask(Task):
    """Evaluates a loop's condition and either enters the body or exits.

    ``while`` loops check before the body; ``repeat_until`` loops check after it.
    """

    def execute(self, stage: StageExecution) -> TaskResult:
        repeat_until = str(stage.context.get(LOOP_TYPE, "while")) == "repeat_until"
        context = stage.context if repeat_until else _at_pass_start(stage)
        expression = str(context.get(LOOP_CONDITION, "") or "")
        maximum = int(context.get(LOOP_MAX_ITERATIONS, DEFAULT_MAX_ITERATIONS) or 0)
        entry_ref = str(context.get(LOOP_TARGET, ""))
        iteration = _iteration_of(context, entry_ref) if repeat_until else _own_iteration(context)

        if not expression:
            return TaskResult.terminal(error=f"loop '{stage.ref_id}': no {LOOP_CONDITION} in stage context")

        evaluation_context = _evaluation_context(context, iteration)
        missing = _identifiers(expression) - set(evaluation_context)
        if missing:
            return TaskResult.terminal(
                error=(f"loop '{stage.ref_id}': undefined identifier(s) {sorted(missing)} in condition {expression!r}")
            )

        try:
            keep_going = bool(evaluate_expression(expression, evaluation_context))
        except ExpressionError as exc:
            return TaskResult.terminal(error=f"loop '{stage.ref_id}': condition {expression!r} failed: {exc}")

        if repeat_until:
            return self._repeat_until(stage, keep_going, iteration, maximum)
        return self._while(stage, context, keep_going, iteration, exhausted=iteration >= maximum > 0)

    def _while(
        self,
        stage: StageExecution,
        context: dict[str, Any],
        keep_going: bool,
        iteration: int,
        exhausted: bool,
    ) -> TaskResult:
        if exhausted or not keep_going:
            return TaskResult.jump_to(
                _exit_ref(stage),
                context={
                    LOOP_EXIT: True,
                    LOOP_EXHAUSTED: exhausted,
                    LOOP_ITERATION: iteration,
                    LOOP_NONCE: None,
                    JUMP_COUNT: 0,
                },
                outputs={**_loop_variables(context), "loop_iteration": iteration, "loop_iterations": iteration},
            )

        return TaskResult.success(
            context={LOOP_ITERATION: iteration, LOOP_NONCE: None},
            outputs=_pass_outputs(stage.ref_id, context, iteration),
        )

    def _repeat_until(self, stage: StageExecution, satisfied: bool, iteration: int, maximum: int) -> TaskResult:
        if satisfied:
            return TaskResult.success(
                context={LOOP_NONCE: None},
                outputs={"loop_iterations": iteration + 1, "loop_exhausted": False},
            )

        if iteration + 1 >= maximum > 0:
            return TaskResult.failed_continue(
                error=f"loop '{stage.ref_id}' exceeded max_iterations={maximum}",
                outputs={"loop_iterations": iteration + 1, "loop_exhausted": True},
            )

        return TaskResult.jump_to(
            str(stage.context.get(LOOP_TARGET, "")),
            context={
                **_loop_variables(stage.context),
                LOOP_ITERATION: iteration + 1,
                LOOP_NONCE: uuid4().hex,
                JUMP_COUNT: 0,
            },
        )


class LoopEntryTask(Task):
    """Publishes a repeat-until loop's variables at the top of each iteration.

    The entry stage is the jump-back target, so the condition's jump lands its
    carried state here. Without publishing that state as outputs, the body
    hydrates from its own stale copy of the previous iteration.
    """

    def execute(self, stage: StageExecution) -> TaskResult:
        context = _at_pass_start(stage)
        iteration = _own_iteration(context)
        return TaskResult.success(
            context={LOOP_ITERATION: iteration, LOOP_NONCE: None},
            outputs=_pass_outputs(stage.ref_id, context, iteration),
        )


class LoopBackTask(Task):
    """Closes a ``while`` loop: jumps back to the condition, or exits cleanly."""

    def execute(self, stage: StageExecution) -> TaskResult:
        context = stage.context

        if context.get(LOOP_EXIT):
            iteration = int(context.get(LOOP_ITERATION, 0) or 0)
            exhausted = bool(context.get(LOOP_EXHAUSTED))
            outputs = {"loop_iterations": iteration, "loop_exhausted": exhausted}
            maximum = context.get(LOOP_MAX_ITERATIONS, DEFAULT_MAX_ITERATIONS)
            if exhausted:
                # The loop gave up rather than converging. Continue past it so
                # downstream compensation can run, but record the failure.
                return TaskResult.failed_continue(
                    error=f"loop '{stage.ref_id}' exceeded max_iterations={maximum}",
                    outputs=outputs,
                    context={LOOP_EXIT: False},
                )
            return TaskResult.success(context={LOOP_EXIT: False}, outputs=outputs)

        target = str(context.get(LOOP_TARGET, ""))
        return TaskResult.jump_to(
            target,
            context={
                **_loop_variables(stage.context),
                LOOP_ITERATION: _iteration_of(context, target) + 1,
                LOOP_NONCE: uuid4().hex,
                JUMP_COUNT: 0,
            },
        )
