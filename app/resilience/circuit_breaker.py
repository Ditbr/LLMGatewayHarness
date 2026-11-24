from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitOpenError(Exception):
    """All eligible upstream circuits are open or have no free probes."""


@dataclass
class _WindowBucket:
    tick: int = -1
    successes: int = 0
    failures: int = 0


@dataclass(frozen=True, eq=False)
class CircuitPermit:
    generation: int


class CircuitBreaker:
    """Single-event-loop circuit breaker with a bounded, rolling sample window."""

    def __init__(
        self,
        window_seconds: float,
        min_requests: int,
        failure_rate_threshold: float,
        cooldown_seconds: float,
        half_open_max_probes: int,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.state = CircuitState.CLOSED
        self._clock = clock
        self._buckets = [_WindowBucket() for _ in range(10)]
        self._bucket_seconds = window_seconds / len(self._buckets)
        self._min_requests = min_requests
        self._threshold = failure_rate_threshold
        self._cooldown = cooldown_seconds
        self._max_probes = half_open_max_probes
        self._probes: set[CircuitPermit] = set()
        self._probe_succeeded = False
        self._generation = 0
        self._opened_at = 0.0
        self._state_observer: Callable[[CircuitState], None] | None = None

    def observe_state(self, observer: Callable[[CircuitState], None]) -> None:
        self._state_observer = observer
        observer(self.state)

    def _transition(self, state: CircuitState) -> None:
        self.state = state
        self._generation += 1
        self._probes.clear()
        self._probe_succeeded = False
        if state == CircuitState.OPEN:
            self._opened_at = self._clock()
        elif state == CircuitState.CLOSED:
            self._buckets = [_WindowBucket() for _ in self._buckets]
        if self._state_observer is not None:
            self._state_observer(state)

    @property
    def available(self) -> bool:
        if self.state == CircuitState.OPEN:
            return self._clock() - self._opened_at >= self._cooldown
        return self.state == CircuitState.CLOSED or (
            not self._probe_succeeded and len(self._probes) < self._max_probes
        )

    def allow_request(self) -> CircuitPermit:
        if self.state == CircuitState.OPEN:
            if self._clock() - self._opened_at < self._cooldown:
                raise CircuitOpenError("Upstream circuit is open")
            self._transition(CircuitState.HALF_OPEN)
        permit = CircuitPermit(self._generation)
        if self.state == CircuitState.HALF_OPEN:
            if self._probe_succeeded or len(self._probes) >= self._max_probes:
                raise CircuitOpenError("Upstream probe capacity exhausted")
            self._probes.add(permit)
        return permit

    def record_success(self, permit: CircuitPermit) -> None:
        self._record(permit, failed=False)

    def record_failure(self, permit: CircuitPermit) -> None:
        self._record(permit, failed=True)

    def release(self, permit: CircuitPermit) -> None:
        if permit in self._probes:
            self._probes.remove(permit)
            if not self._probes and self._probe_succeeded:
                self._transition(CircuitState.CLOSED)

    def _record(self, permit: CircuitPermit, failed: bool) -> None:
        if permit.generation != self._generation:
            return
        if self.state == CircuitState.HALF_OPEN:
            if permit not in self._probes:
                return
            if failed:
                self._transition(CircuitState.OPEN)
            else:
                self._probe_succeeded = True
                self.release(permit)
            return

        tick = int(self._clock() / self._bucket_seconds)
        index = tick % len(self._buckets)
        bucket = self._buckets[index]
        if bucket.tick != tick:
            bucket = self._buckets[index] = _WindowBucket(tick)
        bucket.failures += failed
        bucket.successes += not failed
        recent = [b for b in self._buckets if 0 <= tick - b.tick < len(self._buckets)]
        failures = sum(b.failures for b in recent)
        total = failures + sum(b.successes for b in recent)
        if total >= self._min_requests and failures / total >= self._threshold:
            self._transition(CircuitState.OPEN)
