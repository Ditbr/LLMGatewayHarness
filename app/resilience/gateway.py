from __future__ import annotations

import hashlib
import math
from contextlib import AsyncExitStack
from dataclasses import dataclass

import anyio
import orjson
from starlette.datastructures import Headers

from app.config import Settings
from app.providers.registry import ProviderRegistry
from app.resilience.circuit_breaker import CircuitBreaker, CircuitState
from app.resilience.rate_limiter import FailOpenRateLimiter, RateLimiter
from app.resilience.retry import RetryPolicy
from app.resilience.token_counter import TokenCounter, estimate_bytes
from app.schemas.openai import ChatCompletionRequest, ChatCompletionResponse


class RateLimitExceeded(Exception):
    def __init__(self, retry_after: float):
        self.retry_after = max(1, math.ceil(retry_after))


class TokenBudgetExceeded(Exception):
    def __init__(self):
        super().__init__("Requested token budget exceeds tenant TPM capacity")


@dataclass
class Reservation:
    prompt_tokens: int
    opened: bool = False
    output_bytes: int = 0
    actual_tokens: int | None = None

    def observe_frame(self, frame: bytes) -> None:
        event = parse_sse_data(frame)
        if event is not None:
            self.observe_event(event)

    def observe_event(self, event: dict) -> None:
        for choice in event.get("choices") or []:
            if isinstance(choice, dict) and isinstance(choice.get("delta"), dict):
                content = choice["delta"].get("content")
                if isinstance(content, str):
                    self.output_bytes += len(content.encode("utf-8"))

    def total(self) -> int:
        if self.actual_tokens is not None:
            return max(0, self.actual_tokens)
        return self.prompt_tokens + estimate_bytes(self.output_bytes) if self.opened else 0


class GatewayResilience:
    def __init__(self, settings: Settings, registry: ProviderRegistry, limiter: RateLimiter | None):
        self.settings = settings
        self.registry = registry
        self.limiter = limiter
        self.counter = TokenCounter()
        self.policy = RetryPolicy(
            settings.retry_max_attempts, settings.retry_base_delay, settings.retry_max_delay
        )
        self.breakers = {
            provider.name: CircuitBreaker(
                settings.cb_window_seconds,
                settings.cb_min_requests,
                settings.cb_failure_rate_threshold,
                settings.cb_cooldown_seconds,
                settings.cb_half_open_max_probes,
            )
            for provider in registry.providers
        }

    def provider_states(self) -> dict[str, CircuitState]:
        return {name: breaker.state for name, breaker in self.breakers.items()}

    async def reserve(
        self, request: ChatCompletionRequest, headers: Headers, cleanup: AsyncExitStack
    ) -> Reservation | None:
        if self.limiter is None:
            return None
        key = tenant_key(headers)
        reservation = Reservation(await self.counter.prompt(request))
        reserved = reservation.prompt_tokens + (
            request.max_tokens or self.settings.rate_limit_default_max_tokens
        )

        if reserved > self.settings.rate_limit_tpm:
            raise TokenBudgetExceeded()

        # Finish acquisition and register its cleanup together even on disconnect.
        with anyio.CancelScope(shield=True):
            decision = await self.limiter.acquire(key, reserved)
            if not decision.allowed:
                raise RateLimitExceeded(decision.retry_after)
            backend = decision.backend or self.limiter

            async def settle() -> None:
                with anyio.CancelScope(shield=True):
                    await FailOpenRateLimiter.reconcile_on(
                        backend, key, reserved, reservation.total()
                    )

            cleanup.push_async_callback(settle)
        return reservation

    async def record_completion(
        self, reservation: Reservation, response: ChatCompletionResponse
    ) -> None:
        reservation.opened = True
        if response.usage is not None:
            reservation.actual_tokens = response.usage.total_tokens
        else:
            output = 0
            for choice in response.choices:
                output += await self.counter.content(choice.message.content)
            reservation.actual_tokens = reservation.prompt_tokens + output


def parse_sse_data(frame: bytes) -> dict | None:
    if not frame.startswith(b"data: ") or frame == b"data: [DONE]\n\n":
        return None
    payload = b"\n".join(line[6:] for line in frame.split(b"\n") if line.startswith(b"data: "))
    try:
        value = orjson.loads(payload)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def tenant_key(headers: Headers) -> str:
    if api_key := headers.get("x-api-key", "").strip():
        identity = api_key
    else:
        scheme, _, token = headers.get("authorization", "").partition(" ")
        identity = token.strip() if scheme.lower() == "bearer" else ""
    return "anonymous" if not identity else hashlib.sha256(identity.encode()).hexdigest()
