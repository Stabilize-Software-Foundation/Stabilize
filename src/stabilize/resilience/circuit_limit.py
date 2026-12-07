"""The failure limit a workflow circuit is built with: a failure rate over a stated number of calls."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

WINDOW_VARIABLE = "STABILIZE_CIRCUIT_WINDOW"
DEFAULT_WINDOW = 10


def require_window(window: object, name: str = "circuit_window") -> int:
    if isinstance(window, bool) or not isinstance(window, int) or window < 1:
        raise ValueError(f"{name} must be an integer of 1 or more, got {window!r}")
    return window


def window_from_env(environ: Mapping[str, str]) -> int:
    raw = environ.get(WINDOW_VARIABLE)
    if raw is None:
        return DEFAULT_WINDOW
    try:
        window = int(raw)
    except ValueError:
        window = 0
    if window < 1:
        raise ValueError(f"{WINDOW_VARIABLE} must be an integer of 1 or more, got {raw!r}")
    return window


class WindowedLimit:
    """A failure rate over a stated number of calls, in the form resilient-circuit reads.

    resilient-circuit sizes a circuit's window by ``failure_limit.denominator`` and opens the circuit when
    ``failure_rate >= failure_limit``. ``Fraction(5, 10)`` reports a denominator of 2. An instance reports
    ``window`` as its denominator and orders against a number as ``failures / window``, where ``failures`` is the
    smallest count of failures in ``window`` calls that reaches the rate. It is not a number: it supports ordering
    against a number and equality with another instance, and it has no arithmetic.
    """

    __slots__ = ("_failures", "_window")

    def __init__(self, rate: Fraction, window: int) -> None:
        self._window = require_window(window)
        self._failures = math.ceil(Fraction(rate) * window)

    @property
    def numerator(self) -> int:
        return self._failures

    @property
    def denominator(self) -> int:
        return self._window

    def _value(self) -> Fraction:
        return Fraction(self._failures, self._window)

    def __lt__(self, other: Fraction | float) -> bool:
        return self._value() < other

    def __le__(self, other: Fraction | float) -> bool:
        return self._value() <= other

    def __gt__(self, other: Fraction | float) -> bool:
        return self._value() > other

    def __ge__(self, other: Fraction | float) -> bool:
        return self._value() >= other

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, WindowedLimit):
            return NotImplemented
        return (self._failures, self._window) == (other._failures, other._window)

    def __hash__(self) -> int:
        return hash((self._failures, self._window))

    def __repr__(self) -> str:
        return f"WindowedLimit({self._failures} of {self._window})"
