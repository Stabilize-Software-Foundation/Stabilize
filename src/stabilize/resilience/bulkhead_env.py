"""Bulkhead limits read from STABILIZE_BULKHEAD_<TYPE>_MAX_CONCURRENT."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

PREFIX = "STABILIZE_BULKHEAD_"
SUFFIX = "_MAX_CONCURRENT"
DEFAULT = "default"


def env_name(task_type: str) -> str:
    return re.sub(r"[^A-Z0-9]", "_", task_type.upper())


def limits_from_env(environ: Mapping[str, str]) -> dict[str, int]:
    limits: dict[str, int] = {}
    for variable, raw in environ.items():
        if not variable.startswith(PREFIX) or not variable.endswith(SUFFIX):
            continue
        name = variable[len(PREFIX) : -len(SUFFIX)]
        if not name:
            continue
        try:
            limit = int(raw)
        except ValueError:
            limit = 0
        if limit < 1:
            raise ValueError(f"{variable} must be an integer of 1 or more, got {raw!r}")
        limits[name.lower()] = limit
    return limits
