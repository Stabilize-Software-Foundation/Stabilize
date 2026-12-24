"""Text that every store can keep, from the output of another process."""

from __future__ import annotations

REPLACEMENT = "\ufffd"


def output_text(raw: bytes | str | None) -> str:
    """*raw* as UTF-8 text; a byte that is not UTF-8 and a NUL become U+FFFD."""
    if not raw:
        return ""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    return text.replace("\x00", REPLACEMENT)
