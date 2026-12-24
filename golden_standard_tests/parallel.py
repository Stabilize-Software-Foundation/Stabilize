"""Comparing the output of a golden workflow whose three parallel branches can finish in any order."""

from __future__ import annotations


def settled(text: str, separator: str, before: int) -> list[str]:
    """The tokens of *text*, with the three parallel ones that follow the first *before* tokens sorted."""
    tokens = text.split(separator)
    after = before + 3
    return [*tokens[:before], *sorted(tokens[before:after]), *tokens[after:]]
