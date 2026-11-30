"""Sending the statements of one read to PostgreSQL in one round trip."""

from __future__ import annotations

import functools
import os
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

PIPELINE_ENV = "STABILIZE_PG_PIPELINE"


@functools.cache
def pipeline_supported() -> bool:
    """Whether this psycopg and the libpq it loaded have pipeline mode."""
    import psycopg

    pipeline = getattr(psycopg, "Pipeline", None)
    return pipeline is not None and bool(pipeline.is_supported())


def pipeline_enabled() -> bool:
    """False when STABILIZE_PG_PIPELINE is 0, false, no or off."""
    return os.environ.get(PIPELINE_ENV, "1").strip().lower() not in {"0", "false", "no", "off"}


@contextmanager
def batch(conn: Any) -> Iterator[None]:
    """Send the statements executed inside the block together and read their results when it ends.

    Each statement needs a cursor of its own. A pending tenant arm is sent and checked before the block,
    as its own statement. Without pipeline mode, or with it switched off, each statement is sent as it is
    executed.
    """
    arm = getattr(conn, "_stabilize_arm_if_pending", None)
    if arm is not None:
        arm()
    if not (pipeline_enabled() and pipeline_supported()):
        yield
        return
    with conn.pipeline():
        yield
