"""The failure limit a workflow circuit is built with: a failure rate over a stated number of calls."""

from __future__ import annotations

import math
from fractions import Fraction
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import Self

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


class WindowedLimit(Fraction):
    """A failure rate that reports the number of calls it is measured over as its denominator.

    resilient-circuit sizes a circuit's window by ``failure_limit.denominator``, and ``Fraction(5, 10)``
    reports 2. An instance equals ``Fraction(failures, window)`` and reports ``failures`` and ``window``
    unreduced, where ``failures`` is the smallest count of failures in ``window`` calls that reaches the rate.
    """

    _failures: int
    _window: int
    _rate: Fraction

    def __new__(cls, rate: Fraction, window: int) -> Self:
        require_window(window)
        failures = math.ceil(Fraction(rate) * window)
        limit = super().__new__(cls, failures, window)
        limit._failures = failures
        limit._window = window
        limit._rate = Fraction(rate)
        return limit

    @property
    def numerator(self) -> int:
        return self._failures

    @property
    def denominator(self) -> int:
        return self._window

    def __eq__(self, other: object) -> bool:
        return Fraction(self._failures, self._window) == other

    def __hash__(self) -> int:  # type: ignore[override]
        return hash(Fraction(self._failures, self._window))

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (self._rate, self._window))

    def __copy__(self) -> Self:
        return self

    def __deepcopy__(self, memo: Any) -> Self:
        return self
