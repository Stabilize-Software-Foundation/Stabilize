"""The error text of a failed task or stage, read from the shapes it is stored in."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping


def error_in(details: Any) -> str | None:
    """The error text in exception details, or None.

    The engine writes ``{"exception": {"details": {"error": text}}}`` on a task and
    ``{"details": {"error": text}}`` under a stage's ``exception``. ``message`` in
    place of ``error``, and a plain text, are read as well.
    """
    if details is None or details == "":
        return None
    if not isinstance(details, dict):
        return str(details)
    for key in ("message", "error"):
        if details.get(key):
            return str(details[key])
    return error_in(details.get("exception")) or error_in(details.get("details"))


def stage_error(context: Mapping[str, Any]) -> str | None:
    """Why a stage failed: what its task raised, else the ``error`` of the task's result, else a refused jump."""
    return error_in(context.get("exception")) or error_in(context.get("error")) or error_in(context.get("jump_error"))
