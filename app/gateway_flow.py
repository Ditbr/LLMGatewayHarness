from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from typing import TypeVar
from urllib.parse import quote

import anyio
from starlette.datastructures import Headers

from app.cache.manager import MAX_CACHE_BYTES, CacheLookupResult, CacheManager
from app.cache.models import CachedCompletion
from app.observability.metrics import GatewayMetrics, RequestObservation
from app.providers.base import OpenedStream
from app.providers.registry import RouteTarget
from app.resilience.gateway import GatewayResilience, Reservation, parse_sse_data
from app.resilience.token_counter import estimate_bytes
from app.routing.router import RoutePlan, SmartRouter
from app.schemas.openai import ChatCompletionRequest, Usage
from app.schemas.sse import SSE_DONE, StreamFrame

T = TypeVar("T")


class RequestFlow:
    def __init__(
        self,
        router: SmartRouter,
        cache: CacheManager,
        metrics: GatewayMetrics,
        observation: RequestObservation,
    ):
        self.router = router
        self.cache = cache
        self.metrics = metrics
        self.observation = observation
        self.plan: RoutePlan | None = None
        self.lookup = CacheLookupResult("NONE")
        self.target: RouteTarget | None = None

    async def prepare(
        self, body: ChatCompletionRequest, headers: Headers, resilience: GatewayResilience
    ) -> None:
        self.plan = self.router.classify_and_plan(body, resilience.breakers)
        self.observation.route_tier = self.plan.tier
        self.observation.routed_model = self.plan.model
        self.lookup = await self.cache.lookup(
            body, self.plan.model, self.observation.tenant_hash, headers.get("X-Cache-Control", "")
        )
        self.observation.cache_status = self.lookup.status
        self.observation.semantic_checked = (
            self.lookup.query is not None and self.lookup.query.vector is not None
        )
        if self.lookup.entry is not None:
            self.observation.provider = "cache"
            self.observation.routed_model = self.lookup.entry.model
            self.report_usage(self.lookup.entry.usage)

    def headers(self) -> dict[str, str]:
        if self.plan is None:
            return {}
        return {
            "X-Cache": self.lookup.status,
            "X-Route-Tier": self.plan.tier,
            "X-Routed-Model": quote(self.observation.routed_model, safe=":@/-_."),
        }

    async def attempt(
        self,
        target: RouteTarget,
        call: Callable[[], Awaitable[T]],
        cleanup: AsyncExitStack | None = None,
    ) -> T:
        self.target = target
        self.observation.provider = target.provider.name
        self.observation.routed_model = target.upstream_model
        self.router.on_start(target)
        gauge = None
        if self.metrics.settings.metrics_enabled:
            gauge = self.metrics.in_flight.labels(
                *self.metrics.labels(target.provider.name, target.upstream_model)
            )
            gauge.inc()

        def finish(ttft: float | None) -> None:
            self.router.on_end(target, ttft, ttft is not None)
            if gauge is not None:
                gauge.dec()

        try:
            result = await call()
        except BaseException:
            finish(None)
            raise
        if isinstance(result, OpenedStream) and cleanup is not None:
            cleanup.callback(finish, result.stats.ttft_seconds)
        else:
            finish(None)
        return result

    @property
    def can_store(self) -> bool:
        return (
            self.lookup.query is not None
            and self.plan is not None
            and self.target == self.plan.targets[0]
        )

    async def store(self, entry: CachedCompletion | None) -> None:
        if self.can_store and entry is not None:
            # Cache writes have their own short budget after completing upstream work.
            with anyio.move_on_after(min(1.0, self.cache.settings.redis_timeout * 3)):
                await self.cache.store(self.lookup.query, entry)

    def report_usage(self, usage: Usage | None) -> None:
        if usage is not None:
            self.observation.prompt_tokens = usage.prompt_tokens
            self.observation.completion_tokens = usage.completion_tokens


class StreamCapture:
    def __init__(self, flow: RequestFlow, reservation: Reservation | None):
        self.flow = flow
        self.reservation = reservation
        self.parts: list[str] = []
        self.output_bytes = 0
        self.model: str | None = None
        self.reason: str | None = None
        self.done = False
        self.cacheable = flow.can_store

    def observe(self, frame: bytes) -> None:
        if frame == SSE_DONE:
            self.done = True
            return
        if not frame.startswith(b"data: "):
            return
        event = frame.event if isinstance(frame, StreamFrame) else parse_sse_data(frame)
        if event is None:
            return
        choices = event.get("choices") or []
        for choice in choices:
            if not isinstance(choice, dict):
                self._disable_cache()
                continue
            delta = choice.get("delta") or {}
            if (
                choice.get("index", 0) != 0
                or len(choices) != 1
                or not isinstance(delta, dict)
                or set(delta) - {"role", "content"}
                or choice.get("logprobs") is not None
            ):
                self._disable_cache()
            if isinstance(delta, dict) and (text := delta.get("content")) and isinstance(text, str):
                self.flow.observation.output()
                self.output_bytes += len(text.encode("utf-8"))
                if self.output_bytes > MAX_CACHE_BYTES:
                    self._disable_cache()
                if self.cacheable:
                    self.parts.append(text)
            if isinstance(choice.get("finish_reason"), str):
                self.reason = choice["finish_reason"]
        if self.reservation is not None:
            self.reservation.output_bytes = self.output_bytes
        if isinstance(event.get("model"), str):
            self.model = event["model"]

    def _disable_cache(self) -> None:
        self.cacheable = False
        self.parts.clear()

    def entry(self, usage: Usage | None) -> CachedCompletion | None:
        if self.done and self.cacheable and self.model and self.reason in {"stop", "length"}:
            return CachedCompletion.from_text("".join(self.parts), self.model, self.reason, usage)
        return None

    def finish(self, usage: Usage | None) -> None:
        if usage is not None:
            self.flow.report_usage(usage)
        elif self.flow.lookup.entry is None:
            self.flow.observation.prompt_tokens = (
                self.reservation.prompt_tokens if self.reservation else 0
            )
            self.flow.observation.completion_tokens = estimate_bytes(self.output_bytes)
