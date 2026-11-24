from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

from redis.exceptions import RedisError

logger = logging.getLogger(__name__)
T = TypeVar("T")


class RedisFailOpenGuard:
    """Share cooldown and recovery probes among users of one Redis pool."""

    def __init__(self, cooldown_seconds: float = 5.0, clock: Callable[[], float] = time.monotonic):
        self._cooldown = cooldown_seconds
        self._clock = clock
        self._degraded_until: float | None = None
        self._outage = 0
        self._probe_in_flight = False

    @property
    def degraded(self) -> bool:
        return self._degraded_until is not None

    async def run(
        self, primary: Callable[[], Awaitable[T]], fallback: Callable[[], Awaitable[T]]
    ) -> T:
        probing = self._degraded_until is not None
        if probing:
            if self._clock() < self._degraded_until or self._probe_in_flight:
                return await fallback()
            self._probe_in_flight = True

        outage = self._outage
        try:
            result = await primary()
        except (RedisError, OSError) as exc:
            if outage == self._outage:
                if not self.degraded:
                    logger.warning("Redis unavailable, using local backends: %s", exc)
                    self._outage += 1
                self._degraded_until = self._clock() + self._cooldown
        else:
            if probing:
                logger.info("Redis recovered")
                self._degraded_until = None
            return result
        finally:
            if probing:
                self._probe_in_flight = False
        return await fallback()
