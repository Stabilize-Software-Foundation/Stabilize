"""The tests a stored manual proof names: the `test-id: ` lines above its diff."""

from __future__ import annotations

from pathlib import Path

HEADER = "test-id: "


def test_ids(diff: Path) -> list[str]:
    ids = []
    for line in diff.read_text().splitlines():
        if not line.startswith(HEADER):
            break
        ids.append(line[len(HEADER) :].strip())
    return ids
