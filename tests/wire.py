"""Counting round trips to PostgreSQL from libpq's own protocol trace.

A round trip is one frontend Query or Sync message, or a Flush that follows statements not yet synced:
libpq waits for the server after each. Statements sent in pipeline mode share one Sync. A Flush with
nothing sent since the last Sync or Flush asks the server for nothing new, and psycopg sends one after
the Sync that ends a pipeline; it is not counted. Needs libpq 14 or later.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

UNSYNCED = ("Parse", "Bind", "Describe", "Execute", "Close")


class Wire:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        self._read = 0
        self._traced: set[int] = set()
        self._unsynced = False

    def on_borrow(self, conn: Any) -> None:
        """PoolOptions.on_borrow: start tracing a connection the first time it is borrowed."""
        from psycopg import pq

        if id(conn.pgconn) in self._traced:
            return
        conn.pgconn.trace(self._fd)
        conn.pgconn.set_trace_flags(pq.Trace.SUPPRESS_TIMESTAMPS)
        self._traced.add(id(conn.pgconn))

    def cut(self) -> list[str]:
        """The round trips sent since the last cut, each as its message type and what libpq printed after it."""
        with open(self.path, "rb") as fh:
            fh.seek(self._read)
            data = fh.read()
        complete = data.rfind(b"\n") + 1
        self._read += complete
        trips = []
        for line in data[:complete].decode(errors="replace").splitlines():
            fields = line.split("\t")
            if len(fields) < 3 or fields[0] != "F":
                continue
            kind = fields[2]
            if kind in ("Query", "Sync") or (kind == "Flush" and self._unsynced):
                trips.append(" ".join(fields[2:]).strip())
            self._unsynced = kind in UNSYNCED
        return trips

    def close(self) -> None:
        os.close(self._fd)
