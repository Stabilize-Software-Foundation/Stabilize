"""The pooled connections each thread holds, so a read can run on the one its thread already has.

A thread that holds a connection and takes a second one from the same pool waits for a connection only
other threads can give back. When every connection of a pool is held by such a thread, none of them is
given back until the pool's wait times out. Reads made by the engine while its thread holds a connection
of the same pool, armed for the same tenant, therefore run on the held connection, inside whatever
transaction is open on it. SQLite stores have always behaved so: they have one connection per thread.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

_local = threading.local()


@contextmanager
def holding(pool: Any, conn: Any, scope: tuple[Any, ...]) -> Iterator[None]:
    """Record that this thread holds *conn* of *pool*, armed for *scope*, for the length of the block."""
    stacks: dict[int, list[tuple[Any, tuple[Any, ...]]]] = _local.__dict__.setdefault("stacks", {})
    stack = stacks.setdefault(id(pool), [])
    stack.append((conn, scope))
    try:
        yield
    finally:
        stack.pop()
        if not stack:
            del stacks[id(pool)]


def held(pool: Any, scope: tuple[Any, ...]) -> Any | None:
    """The connection of *pool* this thread took last and still holds, when it is armed for *scope*."""
    stack = getattr(_local, "stacks", {}).get(id(pool))
    if not stack:
        return None
    conn, held_scope = stack[-1]
    return conn if held_scope == scope else None


@contextmanager
def joined(conn: Any) -> Iterator[Any]:
    """Mark *conn* as used by a read that joined its holder, so the read's statements stay in the holder's transaction.

    ``framing.read_together`` sends statements outside a transaction block, which a read made inside
    ``store.transaction()`` before the block's first statement would otherwise do.
    """
    conn._stabilize_joined = getattr(conn, "_stabilize_joined", 0) + 1
    try:
        yield conn
    finally:
        conn._stabilize_joined -= 1


@contextmanager
def set_apart(conn: Any) -> Iterator[Any]:
    """Run the block's statements on a held connection so that their failure leaves its transaction usable."""
    with conn.transaction():
        yield conn
