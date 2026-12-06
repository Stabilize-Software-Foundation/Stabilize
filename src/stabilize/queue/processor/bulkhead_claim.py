"""Claiming a RunTask only while its bulkhead has a free execution slot."""

from __future__ import annotations

import inspect
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any

from stabilize.queue.messages import RunTask

if TYPE_CHECKING:
    from stabilize.queue.messages import Message

REFUSED = object()
_NEEDED = ("saturated", "reserve", "on_slot_freed", "forget_listener")


def takes_skip(queue: Any) -> bool:
    """Whether the queue's class leaves the task types it is given unclaimed."""
    poll = getattr(type(queue), "poll_many", None)
    if not callable(poll) or not getattr(type(queue), "skips_task_types", False):
        return False
    try:
        return "skip" in inspect.signature(poll).parameters
    except (TypeError, ValueError):
        return False


def slot_for(processor: Any, message: Message) -> Any:
    """A context holding the message's bulkhead slot; REFUSED when the bulkhead has none free."""
    manager = getattr(processor, "_task_bulkheads", None)
    if manager is None or not isinstance(message, RunTask):
        return nullcontext()
    reservation = manager.reserve(message.task_type)
    return REFUSED if reservation is None else reservation


def watch_bulkheads(processor: Any) -> None:
    """Find the RunTask handler's bulkhead manager and have a freed slot wake the poll loop."""
    processor._task_bulkheads = None
    if not getattr(processor.config, "bulkhead_aware_claim", True) or not takes_skip(processor.queue):
        return
    manager = getattr(processor._handlers.get(RunTask), "bulkhead_manager", None)
    if manager is None or not all(callable(getattr(manager, name, None)) for name in _NEEDED):
        return
    manager.on_slot_freed(processor._wake.signal)
    processor._task_bulkheads = manager


def unwatch_bulkheads(processor: Any) -> None:
    manager, processor._task_bulkheads = processor._task_bulkheads, None
    if manager is not None:
        manager.forget_listener(processor._wake.signal)


def saturated_types(processor: Any) -> frozenset[str]:
    manager = processor._task_bulkheads
    held: frozenset[str] = manager.saturated() if manager is not None else frozenset()
    processor._held_types = held
    return held
