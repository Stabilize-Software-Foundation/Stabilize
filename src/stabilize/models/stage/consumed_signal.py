"""The signal an earlier task of a stage consumed.

``_signal_name`` and ``_signal_data`` name the signal that resumed the task in
progress. When the next task of the stage starts, both move to
``_consumed_signal``, so that task suspends for a signal of its own.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.stage.engine_keys import CONSUMED_SIGNAL

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

NAME = "_signal_name"
DATA = "_signal_data"


def retire_signal(stage: StageExecution) -> None:
    """Move the signal in the stage context, if there is one, to the record of consumed signals."""
    current = {key: stage.context.pop(key) for key in (NAME, DATA) if key in stage.context}
    if current:
        stage.context[CONSUMED_SIGNAL] = current


def last_signal(context: dict[str, Any]) -> dict[str, Any]:
    """The name and data of the signal the last resumed task of the stage received; empty without one."""
    if NAME in context:
        return {}
    consumed = context.get(CONSUMED_SIGNAL)
    return dict(consumed) if isinstance(consumed, dict) else {}
