"""
app/retry/retry_manager.py
==========================
Async exponential backoff retry utility.

Backoff schedule (default: base_delay=1.0, max_attempts=5)
-----------------------------------------------------------
Attempt 1  → immediate (no delay before first try)
Attempt 2  → wait  1.0 s
Attempt 3  → wait  2.0 s
Attempt 4  → wait  4.0 s
Attempt 5  → wait  8.0 s
             (attempt 5 is the last; raises if it fails)

Total worst-case wait before DLQ: 15 seconds.
At max_attempts=5 with base=1.0 the maximum wait is sum(2^i for i in 0..3) = 15s.

Netflix equivalent
------------------
Netflix uses a combination of exponential backoff + full jitter (random(0, delay))
to prevent thundering-herd after a Neo4j cluster restart.  We add a small jitter
factor here for the same reason.

Usage
-----
    from app.retry.retry_manager import with_retry

    await with_retry(
        lambda: writer.write_node(record),
        max_attempts=settings.retry_max_attempts,
        base_delay=settings.retry_base_delay_seconds,
        record_type=record.type,
    )

    # Raises the last exception if all attempts fail — caller routes to DLQ.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import TypeVar

from app.metrics.prometheus_metrics import records_retried_total
from app.utils.logging import get_logger

log = get_logger(__name__)

T = TypeVar("T")


async def with_retry(
    coro_fn: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    record_type: str = "UNKNOWN",
    jitter: bool = True,
) -> T:
    """
    Execute ``coro_fn`` with exponential backoff retry.

    Parameters
    ----------
    coro_fn:
        A zero-argument async callable that performs the operation.
        e.g. ``lambda: writer.write_node(record)``
    max_attempts:
        Total number of attempts including the first one.
        Minimum 1 (no retries, raises immediately on failure).
    base_delay:
        Base delay in seconds.  Multiplied by 2^(attempt-1) for each retry.
    record_type:
        Used in log and metrics labels.  E.g. "NODE" or "EDGE".
    jitter:
        If True, adds random(0, delay * 0.1) to each sleep to avoid
        thundering herd when many messages fail simultaneously.

    Returns
    -------
    T:
        The return value of ``coro_fn`` on success.

    Raises
    ------
    Exception:
        Re-raises the last exception if all ``max_attempts`` are exhausted.
        The caller is responsible for routing the record to the DLQ.
    """
    last_exc: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            result = await coro_fn()
            if attempt > 1:
                log.info(
                    "retry_succeeded",
                    record_type=record_type,
                    attempt=attempt,
                )
            return result

        except Exception as exc:  # noqa: BLE001
            last_exc = exc

            if attempt == max_attempts:
                log.error(
                    "retry_exhausted",
                    record_type=record_type,
                    attempt=attempt,
                    max_attempts=max_attempts,
                    error=str(exc),
                    exc_info=True,
                )
                break

            # Exponential backoff: 1s, 2s, 4s, 8s, …
            delay = base_delay * (2 ** (attempt - 1))
            if jitter:
                delay += random.uniform(0, delay * 0.1)  # ±10% jitter

            log.warning(
                "retry_attempt",
                record_type=record_type,
                attempt=attempt,
                max_attempts=max_attempts,
                delay_seconds=round(delay, 3),
                error=str(exc),
            )

            records_retried_total.labels(record_type=record_type).inc()
            await asyncio.sleep(delay)

    # This point is only reached when all attempts fail
    raise last_exc  # type: ignore[misc]
