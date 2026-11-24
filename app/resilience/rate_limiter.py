from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)
_IDLE_SECONDS = 120


@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    retry_after: float
    remaining_rpm: int
    remaining_tpm: int
    backend: RateLimiter | None = field(default=None, repr=False, compare=False)


class RateLimiter(Protocol):
    async def acquire(self, key: str, tokens: int) -> RateLimitDecision: ...

    async def reconcile(self, key: str, reserved_tokens: int, actual_tokens: int) -> None: ...


@dataclass
class _Bucket:
    rpm: float
    tpm: float
    updated_at: float


class MemoryRateLimiter:
    def __init__(self, rpm: int, tpm: int, clock: Callable[[], float] = time.monotonic):
        self.rpm = rpm
        self.tpm = tpm
        self._clock = clock
        self._lock = asyncio.Lock()
        self._buckets: OrderedDict[str, _Bucket] = OrderedDict()

    def _refill(self, key: str) -> _Bucket:
        now = self._clock()
        while self._buckets:
            oldest = next(iter(self._buckets.values()))
            if now - oldest.updated_at < _IDLE_SECONDS:
                break
            self._buckets.popitem(last=False)
        entry = self._buckets.pop(key, None)
        if entry is None:
            entry = _Bucket(self.rpm, self.tpm, now)
        elapsed = now - entry.updated_at
        entry.rpm = min(self.rpm, entry.rpm + elapsed * self.rpm / 60)
        entry.tpm = min(self.tpm, entry.tpm + elapsed * self.tpm / 60)
        entry.updated_at = now
        self._buckets[key] = entry
        return entry

    async def acquire(self, key: str, tokens: int) -> RateLimitDecision:
        async with self._lock:
            entry = self._refill(key)
            allowed = entry.rpm >= 1 and entry.tpm >= tokens
            wait = 0
            if allowed:
                entry.rpm -= 1
                entry.tpm -= tokens
            elif tokens <= self.tpm:
                wait = max(
                    1,
                    math.ceil(
                        max(
                            (1 - entry.rpm) * 60 / self.rpm,
                            (tokens - entry.tpm) * 60 / self.tpm,
                        )
                    ),
                )
            return RateLimitDecision(allowed, wait, int(entry.rpm), int(entry.tpm), self)

    async def reconcile(self, key: str, reserved_tokens: int, actual_tokens: int) -> None:
        async with self._lock:
            entry = self._refill(key)
            entry.tpm = min(self.tpm, max(0, entry.tpm + (reserved_tokens - actual_tokens)))


_BUCKET_SCRIPT = """
local operation, rpm_capacity, tpm_capacity, amount, ttl =
    ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + tonumber(clock[2]) / 1000
local values = redis.call('HMGET', KEYS[1], 'rpm_tokens', 'tpm_tokens', 'last_refill')
local last = tonumber(values[3]) or now
now = math.max(now, last)
local elapsed = now - last
local rpm = math.min(rpm_capacity, (tonumber(values[1]) or rpm_capacity) +
    elapsed * rpm_capacity / 60000)
local tpm = math.min(tpm_capacity, (tonumber(values[2]) or tpm_capacity) +
    elapsed * tpm_capacity / 60000)
local allowed, wait = 1, 0
if operation == 'reconcile' then
    tpm = math.min(tpm_capacity, math.max(0, tpm + amount))
elseif amount > tpm_capacity then
    return {0, 0, math.floor(rpm), math.floor(tpm)}
elseif rpm >= 1 and tpm >= amount then
    rpm = rpm - 1
    tpm = tpm - amount
else
    allowed = 0
    wait = math.max(1, math.ceil(math.max((1 - rpm) * 60 / rpm_capacity,
        (amount - tpm) * 60 / tpm_capacity)))
end
redis.call('HSET', KEYS[1], 'rpm_tokens', rpm, 'tpm_tokens', tpm, 'last_refill', now)
redis.call('PEXPIRE', KEYS[1], ttl)
return {allowed, wait, math.floor(rpm), math.floor(tpm)}
"""


class RedisRateLimiter:
    def __init__(self, client: Redis, rpm: int, tpm: int, namespace: str = "llmharness:rate:v1"):
        self._script = client.register_script(_BUCKET_SCRIPT)
        self.rpm = rpm
        self.tpm = tpm
        self.namespace = namespace

    async def _update(self, key: str, operation: str, amount: int) -> list[int]:
        return await self._script(
            keys=[f"{self.namespace}:{key}"],
            args=[operation, self.rpm, self.tpm, amount, _IDLE_SECONDS * 1000],
        )

    async def acquire(self, key: str, tokens: int) -> RateLimitDecision:
        allowed, wait, rpm, tpm = await self._update(key, "acquire", tokens)
        return RateLimitDecision(bool(allowed), wait, rpm, tpm, self)

    async def reconcile(self, key: str, reserved_tokens: int, actual_tokens: int) -> None:
        await self._update(key, "reconcile", reserved_tokens - actual_tokens)


class FailOpenRateLimiter:
    """Pin each reservation to the backend that accepted it."""

    def __init__(
        self,
        primary: RateLimiter,
        fallback: RateLimiter,
        cooldown_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.primary = primary
        self.fallback = fallback
        self._cooldown = cooldown_seconds
        self._clock = clock
        self._degraded = False
        self._degraded_until = 0.0
        self._outage = 0
        self._probe_in_flight = False

    async def acquire(self, key: str, tokens: int) -> RateLimitDecision:
        probing = self._degraded
        if probing:
            if self._clock() < self._degraded_until or self._probe_in_flight:
                return await self.fallback.acquire(key, tokens)
            self._probe_in_flight = True

        outage = self._outage
        try:
            decision = await self.primary.acquire(key, tokens)
        except (RedisError, OSError) as exc:
            # Ignore results from calls that were already in flight when the outage began.
            if outage == self._outage:
                if not self._degraded:
                    logger.warning("Redis rate limiter unavailable, using local buckets: %s", exc)
                    self._outage += 1
                self._degraded = True
                self._degraded_until = self._clock() + self._cooldown
        else:
            if probing:
                logger.info("Redis rate limiter recovered")
                self._degraded = False
            return decision
        finally:
            if probing:
                self._probe_in_flight = False
        return await self.fallback.acquire(key, tokens)

    async def reconcile(self, key: str, reserved_tokens: int, actual_tokens: int) -> None:
        await self.reconcile_on(self.primary, key, reserved_tokens, actual_tokens)

    @staticmethod
    async def reconcile_on(
        backend: RateLimiter, key: str, reserved_tokens: int, actual_tokens: int
    ) -> None:
        try:
            await backend.reconcile(key, reserved_tokens, actual_tokens)
        except (RedisError, OSError) as exc:
            # A failed Redis settlement must not credit an unrelated local bucket.
            logger.warning("Rate-limit settlement failed: %s", exc)
