"""Execution slots of the task bulkheads: reservations made at claim time and one call's wait for its slot."""

from __future__ import annotations

import logging
import threading
import time
from typing import TYPE_CHECKING, Any, Self

if TYPE_CHECKING:
    from collections.abc import Callable

    from bulkman.threading import BulkheadThreading

logger = logging.getLogger(__name__)

CAPACITY_RETRY_SECONDS = 5.0
WAIT_LOG_SECONDS = 1.0

_bound = threading.local()


class Call:
    def __init__(self, func: Callable[..., Any]) -> None:
        self.func = func
        self.began = threading.Event()
        self.settled = threading.Event()
        self.started = 0.0

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.started = time.monotonic()
        self.began.set()
        self.settled.set()
        return self.func(*args, **kwargs)

    def settle(self, _future: Any = None) -> None:
        self.settled.set()


class Reservation:
    def __init__(self, slots: SlotLedger, bulkhead: BulkheadThreading) -> None:
        self._slots = slots
        self.bulkhead = bulkhead
        self._open = True

    def submitted(self) -> None:
        self._close(freed=False)

    def release(self) -> None:
        self._close(freed=True)

    def _close(self, *, freed: bool) -> None:
        with self._slots.lock:
            if not self._open:
                return
            self._open = False
            self._slots.awaiting[id(self.bulkhead)] -= 1
        if freed:
            self._slots.slot_freed()

    def __enter__(self) -> Self:
        _bound.reservation = self
        return self

    def __exit__(self, *exc: object) -> None:
        _bound.reservation = None
        self.release()


def bound_reservation(bulkhead: BulkheadThreading) -> Reservation | None:
    reservation: Reservation | None = getattr(_bound, "reservation", None)
    if reservation is not None and reservation.bulkhead is bulkhead:
        return reservation
    return None


class SlotLedger:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.awaiting: dict[int, int] = {}
        self._listeners: list[Callable[[], None]] = []
        self._watched = False

    def free(self, bulkhead: BulkheadThreading) -> int:
        in_flight = int(bulkhead.get_stats()["in_flight_count"])
        return int(bulkhead.config.max_concurrent_calls) - in_flight - self.awaiting.get(id(bulkhead), 0)

    def reserve(self, bulkhead: BulkheadThreading) -> Reservation | None:
        with self.lock:
            if self.free(bulkhead) <= 0:
                self._watched = True
                return None
            self.awaiting[id(bulkhead)] = self.awaiting.get(id(bulkhead), 0) + 1
        return Reservation(self, bulkhead)

    def full(self, bulkhead: BulkheadThreading) -> bool:
        with self.lock:
            if self.free(bulkhead) > 0:
                return False
            self._watched = True
            return True

    def listen(self, listener: Callable[[], None]) -> None:
        with self.lock:
            if listener not in self._listeners:
                self._listeners.append(listener)

    def forget(self, listener: Callable[[], None]) -> None:
        with self.lock:
            if listener in self._listeners:
                self._listeners.remove(listener)

    def slot_freed(self, _future: Any = None) -> None:
        with self.lock:
            if not self._watched:
                return
            self._watched = False
            listeners = list(self._listeners)
        for listener in listeners:
            try:
                listener()
            except Exception:
                logger.warning("A listener for freed bulkhead slots raised", exc_info=True)
