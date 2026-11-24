from __future__ import annotations

import math
import os
import time
from dataclasses import dataclass, field

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
)

from app.config import Settings
from app.observability.logging import log_access
from app.resilience.circuit_breaker import CircuitBreaker, CircuitState

_STATE = {CircuitState.CLOSED: 0, CircuitState.HALF_OPEN: 1, CircuitState.OPEN: 2}


@dataclass
class RequestObservation:
    trace_id: str
    started: float = field(default_factory=time.monotonic)
    tenant_hash: str = "anonymous"
    requested_model: str = ""
    routed_model: str = ""
    route_tier: str = "unplanned"
    provider: str = "none"
    stream: bool = False
    status_code: int = 500
    cache_status: str = "NONE"
    semantic_checked: bool = False
    error_type: str | None = None
    ttft: float | None = None
    tpot: float | None = None
    prompt_tokens: int = 0
    completion_tokens: int = 0
    first_output: float | None = None
    output_chunks: int = 0

    def output(self) -> None:
        now = time.monotonic()
        self.output_chunks += 1
        if self.first_output is None:
            self.first_output = now
            self.ttft = now - self.started
        else:
            self.tpot = (now - self.first_output) / (self.output_chunks - 1)

    def fields(self, total: float) -> dict:
        return {
            "trace_id": self.trace_id,
            "tenant_hash": self.tenant_hash,
            "requested_model": self.requested_model,
            "routed_model": self.routed_model,
            "route_tier": self.route_tier,
            "provider": self.provider,
            "stream": self.stream,
            "status_code": self.status_code,
            "cache_status": self.cache_status,
            "ttft_ms": None if self.ttft is None else self.ttft * 1000,
            "tpot_ms": None if self.tpot is None else self.tpot * 1000,
            "total_ms": total * 1000,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "error_type": self.error_type,
        }


class GatewayMetrics:
    def __init__(self, settings: Settings, models: frozenset[str]):
        self.settings = settings
        self.models = models.union(settings.metrics_model_prices)
        self.registry = CollectorRegistry()
        self._multiprocess_path = os.getenv("PROMETHEUS_MULTIPROC_DIR")
        self._scrape_registry = self.registry
        if self._multiprocess_path:
            self._scrape_registry = CollectorRegistry()
            multiprocess.MultiProcessCollector(self._scrape_registry, path=self._multiprocess_path)
        upstream = ("provider", "model")
        kwargs = {"registry": self.registry, "namespace": "llm_gateway"}
        self.requests = Counter(
            "requests",
            "Gateway requests",
            (*upstream, "status", "cache_status", "route_tier"),
            **kwargs,
        )
        self.errors = Counter(
            "errors", "Gateway request failures including SSE errors", upstream, **kwargs
        )
        self.in_flight = Gauge(
            "in_flight_requests",
            "In-flight upstream attempts",
            upstream,
            multiprocess_mode="livesum",
            **kwargs,
        )
        self.ttft = Histogram(
            "ttft_seconds",
            "Time to first output",
            upstream,
            buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15),
            **kwargs,
        )
        self.tpot = Histogram(
            "tpot_seconds",
            "Time per output chunk after first output",
            upstream,
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
            **kwargs,
        )
        self.duration = Histogram(
            "request_duration_seconds", "Gateway request duration", (*upstream, "stream"), **kwargs
        )
        self.cache = Counter("cache_events", "Cache lookup outcomes", ("layer", "result"), **kwargs)
        self.tokens = Counter(
            "tokens", "Reported and saved token counts", (*upstream, "type"), **kwargs
        )
        self.cost = Counter(
            "estimated_cost_usd",
            "Estimated model cost at configured rates",
            (*upstream, "kind"),
            **kwargs,
        )
        self.breakers = Gauge(
            "circuit_breaker_state",
            "Closed=0, half-open=1, open=2",
            ("provider",),
            multiprocess_mode="livemax",
            **kwargs,
        )

    def labels(self, provider: str, model: str) -> tuple[str, str]:
        return provider, model if model in self.models else "other"

    def finish(self, data: RequestObservation) -> None:
        total = max(0, time.monotonic() - data.started)
        if self.settings.log_json_enabled:
            log_access(data.fields(total))
        if not self.settings.metrics_enabled:
            return
        labels = self.labels(data.provider, data.routed_model)
        self.requests.labels(
            *labels, str(data.status_code), data.cache_status, data.route_tier
        ).inc()
        if data.error_type or data.status_code >= 400:
            self.errors.labels(*labels).inc()
        self.duration.labels(*labels, str(data.stream).lower()).observe(total)
        if data.ttft is not None:
            self.ttft.labels(*labels).observe(data.ttft)
        if data.tpot is not None:
            self.tpot.labels(*labels).observe(data.tpot)
        status = data.cache_status
        if status == "HIT-EXACT":
            self.cache.labels("exact", "hit").inc()
        elif status == "HIT-SEMANTIC":
            self.cache.labels("exact", "miss").inc()
            self.cache.labels("semantic", "hit").inc()
        elif status == "MISS":
            self.cache.labels("exact", "miss").inc()
            if data.semantic_checked:
                self.cache.labels("semantic", "miss").inc()
        elif status == "BYPASS":
            self.cache.labels("none", "bypass").inc()
        saved = status in {"HIT-EXACT", "HIT-SEMANTIC"}
        prompt, completion = max(0, data.prompt_tokens), max(0, data.completion_tokens)
        if saved:
            self.tokens.labels(*labels, "saved").inc(prompt + completion)
        else:
            self.tokens.labels(*labels, "prompt").inc(prompt)
            self.tokens.labels(*labels, "completion").inc(completion)
        rates = self.settings.metrics_model_prices.get(data.routed_model, (0.0, 0.0))
        cost = (prompt * rates[0] + completion * rates[1]) / 1_000_000
        if math.isfinite(cost) and cost >= 0:
            self.cost.labels(*labels, "saved" if saved else "spent").inc(cost)

    def monitor_breakers(self, breakers: dict[str, CircuitBreaker]) -> None:
        if self.settings.metrics_enabled:
            for name, breaker in breakers.items():
                gauge = self.breakers.labels(name)
                breaker.observe_state(lambda state, gauge=gauge: gauge.set(_STATE[state]))

    def render(self) -> bytes:
        return generate_latest(self._scrape_registry)

    def close(self) -> None:
        if self._multiprocess_path:
            multiprocess.mark_process_dead(os.getpid(), path=self._multiprocess_path)
