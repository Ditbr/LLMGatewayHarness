from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack, asynccontextmanager
from typing import AsyncGenerator, Callable, Dict, Optional, Union

import anyio
import httpx
import orjson
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.config import Settings, get_settings
from app.observability.context import new_trace_id, trace_id_var
from app.providers.base import AbstractProvider, OpenedStream, UpstreamError
from app.providers.registry import ProviderRegistry
from app.resilience.circuit_breaker import CircuitOpenError
from app.resilience.gateway import GatewayResilience, RateLimitExceeded, TokenBudgetExceeded
from app.resilience.rate_limiter import FailOpenRateLimiter, MemoryRateLimiter, RedisRateLimiter
from app.resilience.retry import UPSTREAM_ERRORS, call_upstream, counts_as_failure
from app.schemas.openai import ChatCompletionRequest

GATEWAY_ERRORS = UPSTREAM_ERRORS + (RateLimitExceeded, TokenBudgetExceeded, CircuitOpenError)

logger = logging.getLogger("llm_gateway")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    limits = httpx.Limits(
        max_connections=settings.http_max_connections,
        max_keepalive_connections=settings.http_max_keepalive_connections,
        keepalive_expiry=settings.http_keepalive_expiry,
    )
    timeout = httpx.Timeout(
        connect=settings.timeout_connect,
        read=settings.timeout_read,
        write=settings.timeout_write,
        pool=settings.timeout_pool,
    )
    async with AsyncExitStack() as cleanup:
        app.state.settings = settings
        app.state.http_client = await cleanup.enter_async_context(
            httpx.AsyncClient(limits=limits, timeout=timeout)
        )
        registry = app.state.registry = ProviderRegistry(settings)
        limiter = None
        if settings.rate_limit_enabled:
            memory = MemoryRateLimiter(settings.rate_limit_rpm, settings.rate_limit_tpm)
            limiter = memory
            if settings.rate_limit_backend == "redis":
                redis = await cleanup.enter_async_context(
                    Redis.from_url(
                        settings.redis_url,
                        socket_timeout=settings.redis_timeout,
                        socket_connect_timeout=settings.redis_timeout,
                        retry=Retry(NoBackoff(), 0),
                    )
                )
                limiter = FailOpenRateLimiter(
                    RedisRateLimiter(redis, settings.rate_limit_rpm, settings.rate_limit_tpm),
                    memory,
                    cooldown_seconds=settings.redis_degrade_cooldown_seconds,
                )
        app.state.resilience = GatewayResilience(settings, registry, limiter)
        yield


app = FastAPI(
    title="LLMGatewayHarness",
    version="0.1.0",
    lifespan=lifespan,
)


class TraceIdMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        trace_id = Headers(scope=scope).get("x-trace-id") or new_trace_id()
        token = trace_id_var.set(trace_id)

        async def send_with_trace(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Trace-Id"] = trace_id
            await send(message)

        try:
            await self.app(scope, receive, send_with_trace)
        finally:
            trace_id_var.reset(token)


app.add_middleware(TraceIdMiddleware)


def _extract_passthrough_headers(request: Request) -> Dict[str, str]:
    """Forward X-Mock-* headers for local fault-injection and latency testing."""
    forwarded: Dict[str, str] = {"X-Trace-Id": trace_id_var.get()}
    for k, v in request.headers.items():
        if k.lower().startswith("x-mock-"):
            forwarded[k] = v
    return forwarded


def _stream_error(exc: Exception) -> bytes:
    error = {"message": str(exc) or type(exc).__name__, "type": type(exc).__name__}
    return b"data: " + orjson.dumps({"error": error}) + b"\n\n"


@asynccontextmanager
async def _cancel_on_disconnect(receive: Receive):
    async with anyio.create_task_group() as group:

        async def watch_disconnect() -> None:
            while (await receive())["type"] != "http.disconnect":
                pass
            group.cancel_scope.cancel()

        group.start_soon(watch_disconnect)
        try:
            yield
        finally:
            group.cancel_scope.cancel()


def _upstream_failure(exc: Exception) -> JSONResponse:
    if isinstance(exc, TokenBudgetExceeded):
        return JSONResponse({"detail": str(exc)}, status_code=400)
    if isinstance(exc, RateLimitExceeded):
        return JSONResponse(
            {"detail": "Rate limit exceeded"},
            status_code=429,
            headers={"Retry-After": str(exc.retry_after)},
        )
    if isinstance(exc, CircuitOpenError):
        return JSONResponse({"detail": str(exc)}, status_code=503)
    if isinstance(exc, UpstreamError):
        return JSONResponse(
            {"detail": {"provider": exc.provider, "message": exc.message}},
            status_code=exc.status_code,
            headers={"Retry-After": exc.retry_after} if exc.retry_after else None,
        )
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, httpx.TimeoutException)):
        return JSONResponse({"detail": "Upstream request timed out"}, status_code=504)
    return JSONResponse({"detail": f"Upstream connection error: {exc}"}, status_code=502)


async def _bounded_sse_stream(
    opened: OpenedStream,
    maxsize: int,
    on_error: Callable[[Exception], None] | None = None,
) -> AsyncGenerator[bytes, None]:
    queue: asyncio.Queue[Optional[Union[bytes, Exception]]] = asyncio.Queue(maxsize=maxsize)

    async def produce() -> None:
        try:
            async for frame in opened.frames:
                await queue.put(frame)
        except Exception as exc:
            if on_error is not None:
                on_error(exc)
            await queue.put(exc)
        else:
            await queue.put(None)

    yield opened.first_frame
    producer = asyncio.create_task(produce())
    try:
        while True:
            item = await queue.get()
            if item is None:
                return
            if isinstance(item, Exception):
                yield _stream_error(item)
                return
            yield item
    finally:
        producer.cancel()
        with anyio.CancelScope(shield=True):
            await asyncio.gather(producer, return_exceptions=True)


class ProxyStreamResponse(Response):
    """One ASGI disconnect listener owns cancellation from handshake to final send."""

    def __init__(
        self,
        provider: AbstractProvider,
        client: httpx.AsyncClient,
        body: ChatCompletionRequest,
        headers: Dict[str, str],
        settings: Settings,
        resilience: GatewayResilience | None = None,
        request_headers: Headers | None = None,
    ):
        super().__init__()
        self.provider = provider
        self.client = client
        self.body_request = body
        self.upstream_headers = headers
        self.settings = settings
        self.resilience = resilience
        self.request_headers = request_headers if request_headers is not None else Headers()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async with _cancel_on_disconnect(receive):
            async with AsyncExitStack() as settlement:
                await self._proxy(scope, receive, send, settlement)

    async def _proxy(
        self, scope: Scope, receive: Receive, send: Send, settlement: AsyncExitStack
    ) -> None:
        headers_sent = False
        reservation = None
        breaker = permit = None
        stream_error = None

        def on_error(error: Exception) -> None:
            nonlocal stream_error
            stream_error = error

        async def tracked_send(message: Message) -> None:
            nonlocal headers_sent
            await send(message)
            if message["type"] == "http.response.start":
                headers_sent = True
            elif reservation is not None:
                reservation.observe_frame(message.get("body", b""))

        try:
            deadline = asyncio.get_running_loop().time() + self.settings.timeout_total
            async with asyncio.timeout_at(deadline):
                if self.resilience is not None:
                    reservation = await self.resilience.reserve(
                        self.body_request, self.request_headers, settlement
                    )
                async with AsyncExitStack() as cleanup:
                    if self.resilience is None:
                        opened = await self.provider.open_stream(
                            self.client, self.body_request, self.upstream_headers
                        )
                    else:
                        opened, breaker, permit = await call_upstream(
                            self.resilience.registry.resolve_chain(self.body_request.model),
                            self.resilience.breakers,
                            self.resilience.policy,
                            deadline,
                            lambda target: target.provider.open_stream(
                                self.client,
                                self.body_request.model_copy(
                                    update={"model": target.upstream_model}
                                ),
                                self.upstream_headers,
                            ),
                        )
                    cleanup.push_async_callback(opened.close)
                    if reservation is not None:
                        reservation.opened = True

                        async def record_usage() -> None:
                            if opened.stats.usage is not None:
                                reservation.actual_tokens = opened.stats.usage.total_tokens

                        settlement.push_async_callback(record_usage)

                    frames = _bounded_sse_stream(
                        opened, self.settings.stream_queue_maxsize, on_error
                    )
                    cleanup.push_async_callback(frames.aclose)
                    response = StreamingResponse(
                        frames,
                        media_type="text/event-stream",
                        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
                    )
                    await response.stream_response(tracked_send)
                    if breaker is not None and stream_error is None:
                        breaker.record_success(permit)
                        permit = None
        except GATEWAY_ERRORS as exc:
            if permit is not None and stream_error is None:
                stream_error = exc
            if not headers_sent:
                await _upstream_failure(exc)(scope, receive, send)
            else:
                with anyio.move_on_after(self.settings.timeout_write):
                    await send({"type": "http.response.body", "body": _stream_error(exc)})
        finally:
            if breaker is not None and permit is not None:
                if stream_error is not None and counts_as_failure(stream_error):
                    breaker.record_failure(permit)
                else:
                    breaker.release(permit)


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/chat/completions")
async def chat_completions(body: ChatCompletionRequest, request: Request):
    settings: Settings = request.app.state.settings
    client: httpx.AsyncClient = request.app.state.http_client
    registry: ProviderRegistry = request.app.state.registry

    provider = registry.resolve(body.model)
    extra_headers = _extract_passthrough_headers(request)

    resilience: GatewayResilience = request.app.state.resilience
    if body.stream:
        return ProxyStreamResponse(
            provider, client, body, extra_headers, settings, resilience, request.headers
        )

    response = Response(status_code=499)
    async with _cancel_on_disconnect(request.receive):
        async with AsyncExitStack() as settlement:
            try:
                deadline = asyncio.get_running_loop().time() + settings.timeout_total
                async with asyncio.timeout_at(deadline):
                    reservation = await resilience.reserve(body, request.headers, settlement)
                    result, breaker, permit = await call_upstream(
                        registry.resolve_chain(body.model),
                        resilience.breakers,
                        resilience.policy,
                        deadline,
                        lambda target: target.provider.chat_completion(
                            client,
                            body.model_copy(update={"model": target.upstream_model}),
                            extra_headers,
                        ),
                    )
                    breaker.record_success(permit)
                    if reservation is not None:
                        await resilience.record_completion(reservation, result)
                    response = JSONResponse(content=result.model_dump(exclude_none=True))
            except GATEWAY_ERRORS as exc:
                response = _upstream_failure(exc)
    return response
