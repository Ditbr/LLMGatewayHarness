from __future__ import annotations

import asyncio
import math
import random
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TypeVar

import httpx

from app.providers.base import UpstreamError
from app.providers.registry import RouteTarget
from app.resilience.circuit_breaker import CircuitBreaker, CircuitOpenError, CircuitPermit

T = TypeVar("T")
UPSTREAM_ERRORS = (UpstreamError, TimeoutError, httpx.RequestError)
_RETRY_STATUSES = {429, 500, 502, 503, 504}


def counts_as_failure(error: Exception) -> bool:
    if isinstance(error, UpstreamError):
        return error.status_code == 429 or error.status_code >= 500
    return isinstance(error, (TimeoutError, httpx.RequestError))


def _retryable(error: Exception) -> bool:
    if isinstance(error, UpstreamError):
        return error.status_code in _RETRY_STATUSES
    return counts_as_failure(error)


def _retry_after(error: Exception) -> float:
    if not isinstance(error, UpstreamError) or not error.retry_after:
        return 0
    try:
        return max(0.0, float(int(error.retry_after)))
    except (ValueError, OverflowError):
        try:
            date = parsedate_to_datetime(error.retry_after)
            delay = (date - datetime.now(UTC)).total_seconds()
        except (ValueError, TypeError, OverflowError):
            return 0
        return max(0, delay)


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int
    base_delay: float
    max_delay: float

    def delay(self, attempt: int, error: Exception) -> float:
        try:
            ceiling = math.ldexp(self.base_delay, attempt)
        except OverflowError:
            ceiling = self.max_delay
        return max(random.uniform(0, min(self.max_delay, ceiling)), _retry_after(error))


async def call_upstream(
    targets: Sequence[RouteTarget],
    breakers: dict[str, CircuitBreaker],
    policy: RetryPolicy,
    deadline: float,
    call: Callable[[RouteTarget], Awaitable[T]],
) -> tuple[T, CircuitBreaker, CircuitPermit]:
    """Return the successful attempt and its permit for the caller to finalize."""
    loop = asyncio.get_running_loop()
    last_error: Exception | None = None
    for target in targets:
        breaker = breakers[target.provider.name]
        for attempt in range(policy.max_attempts):
            if loop.time() >= deadline:
                raise TimeoutError("Upstream request timed out")
            try:
                permit = breaker.allow_request()
            except CircuitOpenError:
                break
            try:
                result = await call(target)
            except UPSTREAM_ERRORS as exc:
                if counts_as_failure(exc):
                    breaker.record_failure(permit)
                else:
                    breaker.release(permit)
                if not _retryable(exc):
                    raise
                last_error = exc
                if attempt + 1 == policy.max_attempts:
                    break
                delay = policy.delay(attempt, exc)
                if delay >= deadline - loop.time():
                    break
                if delay > 0:
                    await asyncio.sleep(delay)
            except asyncio.CancelledError:
                if loop.time() >= deadline:
                    breaker.record_failure(permit)
                else:
                    breaker.release(permit)
                raise
            except BaseException:
                breaker.release(permit)
                raise
            else:
                return result, breaker, permit
    if last_error is not None:
        raise last_error
    raise CircuitOpenError("No upstream route is currently available")
