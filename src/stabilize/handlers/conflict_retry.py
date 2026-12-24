"""Running a save again after another writer changed the row it was based on."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import TYPE_CHECKING

from resilient_circuit import ExponentialDelay, RetryWithBackoffPolicy
from resilient_circuit.exceptions import RetryLimitReached

from stabilize.errors import ConcurrencyError
from stabilize.events.txn_scope import held_snapshot, restore_held

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.resilience.config import BackoffConfig

logger = logging.getLogger(__name__)


def retry_conflicts(func: Callable[[], None], context: str, max_retries: int, backoff: BackoffConfig) -> None:
    """Call ``func`` until it raises no ConcurrencyError, at most ``max_retries`` more times.

    ``func`` must read the rows it stores. Events it recorded for a failed attempt
    are dropped before the next one.

    Raises:
        ConcurrencyError: the last conflict, once the retries are used up.
    """
    if max_retries <= 0:
        func()
        return

    policy = RetryWithBackoffPolicy(
        max_retries=max_retries,
        backoff=ExponentialDelay(
            min_delay=timedelta(milliseconds=backoff.min_delay_ms),
            max_delay=timedelta(milliseconds=backoff.max_delay_ms),
            factor=int(backoff.factor),
            jitter=backoff.jitter,
        ),
        should_handle=lambda e: isinstance(e, ConcurrencyError),
    )
    base = held_snapshot()

    @policy
    def attempt() -> None:
        restore_held(base)
        func()

    try:
        attempt()
    except RetryLimitReached as e:
        logger.error("Failed %s after %d attempts due to contention", context, max_retries + 1)
        if isinstance(e.__cause__, ConcurrencyError):
            raise e.__cause__ from e
        raise ConcurrencyError(f"Max retries exceeded for {context}") from e
