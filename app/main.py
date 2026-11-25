from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack, asynccontextmanager
from typing import AsyncGenerator, Callable, Dict, Optional, Union

import anyio
import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from prometheus_client import CONTENT_TYPE_LATEST
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.cache.manager import MAX_CACHE_BYTES, CacheManager
from app.cache.models import CachedCompletion, replay_cached_sse
from app.config import Settings, get_settings
from app.gateway_flow import RequestFlow, StreamCapture
from app.ingress import GatewayIngressMiddleware, is_chat_request
from app.observability.context import new_trace_id, trace_id_var
from app.observability.logging import GatewayLogFormatter
from app.observability.metrics import GatewayMetrics, RequestObservation
from app.providers.base import AbstractProvider, OpenedStream, UpstreamError
from app.providers.registry import ProviderRegistry
from app.resilience.circuit_breaker import CircuitOpenError
from app.resilience.gateway import (
    GatewayResilience,
    RateLimitExceeded,
    TokenBudgetExceeded,
    tenant_key,
)
from app.resilience.rate_limiter import FailOpenRateLimiter, MemoryRateLimiter, RedisRateLimiter
from app.resilience.redis_guard import RedisFailOpenGuard
from app.resilience.retry import UPSTREAM_ERRORS, call_upstream, counts_as_failure
from app.routing.router import SmartRouter
from app.schemas.openai import ChatCompletionRequest
from app.schemas.sse import SSE_DONE, StreamFrame

GATEWAY_ERRORS = UPSTREAM_ERRORS + (RateLimitExceeded, TokenBudgetExceeded, CircuitOpenError)

log_handler = logging.StreamHandler()
log_handler.setFormatter(GatewayLogFormatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
logging.basicConfig(level=logging.INFO, handlers=[log_handler])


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
        redis = None
        if (settings.rate_limit_enabled and settings.rate_limit_backend == "redis") or (
            settings.cache_enabled and settings.cache_backend == "redis"
        ):
            redis = await cleanup.enter_async_context(
                Redis.from_url(
                    settings.redis_url,
                    socket_timeout=settings.redis_timeout,
                    socket_connect_timeout=settings.redis_timeout,
                    retry=Retry(NoBackoff(), 0),
                )
            )
        redis_guard = RedisFailOpenGuard(settings.redis_degrade_cooldown_seconds)
        limiter = None
        if settings.rate_limit_enabled:
            memory = MemoryRateLimiter(settings.rate_limit_rpm, settings.rate_limit_tpm)
            limiter = memory
            if settings.rate_limit_backend == "redis" and redis is not None:
                limiter = FailOpenRateLimiter(
                    RedisRateLimiter(redis, settings.rate_limit_rpm, settings.rate_limit_tpm),
                    memory,
                    guard=redis_guard,
                )
        app.state.resilience = GatewayResilience(settings, registry, limiter)
        app.state.router = SmartRouter(settings, registry)
        metrics = app.state.metrics = GatewayMetrics(settings, app.state.router.models)
        cleanup.callback(metrics.close)
        metrics.monitor_breakers(app.state.resilience.breakers)
        app.state.cache = CacheManager(
            settings,
            app.state.http_client,
            redis if settings.cache_backend == "redis" else None,
            guard=redis_guard,
        )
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

        metrics = getattr(scope["app"].state, "metrics", None) if "app" in scope else None
        observed = None
        if metrics is not None and is_chat_request(scope):
            observed = RequestObservation(trace_id, tenant_hash=tenant_key(Headers(scope=scope)))
            scope.setdefault("state", {})["observation"] = observed
        completed = False

        async def traced_receive() -> Message:
            message = await receive()
            if observed is not None and message["type"] == "http.disconnect" and not completed:
                observed.status_code = 499
                observed.error_type = "ClientDisconnect"
            return message

        async def send_with_trace(message: Message) -> None:
            nonlocal completed
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Trace-Id"] = trace_id
            await send(message)
            if (
                observed is not None
                and message["type"] == "http.response.start"
                and observed.error_type != "ClientDisconnect"
            ):
                observed.status_code = message["status"]
            if message["type"] == "http.response.body" and (
                not message.get("more_body")
                or (observed is not None and observed.stream and message.get("body") == SSE_DONE)
            ):
                completed = True

        try:
            await self.app(scope, traced_receive, send_with_trace)
        except Exception as exc:
            if observed is not None:
                observed.error_type = type(exc).__name__
            raise
        finally:
            if observed is not None:
                metrics.finish(observed)
            trace_id_var.reset(token)


app.add_middleware(GatewayIngressMiddleware)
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
    return StreamFrame.from_event({"error": error})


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
        flow: RequestFlow | None = None,
    ):
        super().__init__()
        self.provider = provider
        self.client = client
        self.body_request = body
        self.upstream_headers = headers
        self.settings = settings
        self.resilience = resilience
        self.flow = flow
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
        capture = None
        opened = None
        final_message = None
        delivery_done = False
        flow = self.flow
        writeback = AsyncExitStack()

        def on_error(error: Exception) -> None:
            nonlocal stream_error
            stream_error = error

        async def tracked_send(message: Message) -> None:
            nonlocal headers_sent, final_message, delivery_done, permit
            body = message.get("body", b"")
            if (
                delivery_done
                and message["type"] == "http.response.body"
                and not message.get("more_body")
            ):
                if capture is not None and capture.cacheable:
                    final_message = message
                else:
                    try:
                        await send(message)
                    except OSError:
                        # The peer may close after receiving the terminal SSE event.
                        pass
                return
            ready_to_cache = (
                capture is not None
                and capture.cacheable
                and stream_error is None
                and body == SSE_DONE
            )
            if ready_to_cache:
                settlement.push_async_callback(writeback.aclose)
                writeback.enter_context(flow.cache.pending_write(flow.lookup.query.exact))
            await send(message)
            if body == SSE_DONE:
                delivery_done = True
                if breaker is not None and permit is not None and stream_error is None:
                    breaker.record_success(permit)
                    permit = None
            if message["type"] == "http.response.start":
                headers_sent = True
            elif capture is not None:
                capture.observe(body)
                if ready_to_cache and (entry := capture.entry(opened.stats.usage)) is not None:

                    async def store_completed_stream() -> None:
                        with anyio.CancelScope(shield=True):
                            await flow.store(entry)

                    writeback.push_async_callback(store_completed_stream)
            elif reservation is not None:
                reservation.observe_frame(message.get("body", b""))

        stream_headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
        try:
            deadline = asyncio.get_running_loop().time() + self.settings.timeout_total
            async with asyncio.timeout_at(deadline):
                if self.resilience is not None:
                    reservation = await self.resilience.reserve(
                        self.body_request, self.request_headers, settlement
                    )
                if flow is not None:
                    await flow.prepare(self.body_request, self.request_headers, self.resilience)
                    if flow.lookup.entry is not None:
                        if reservation is not None:
                            reservation.actual_tokens = 0
                        capture = StreamCapture(flow, None)
                        opts = self.body_request.stream_options
                        replay = replay_cached_sse(
                            flow.lookup.entry,
                            bool(opts and opts.include_usage),
                            self.settings.cache_replay_chunk_size,
                        )
                        await StreamingResponse(
                            replay,
                            media_type="text/event-stream",
                            headers={**stream_headers, **flow.headers()},
                        ).stream_response(tracked_send)
                        return

                async with AsyncExitStack() as cleanup:
                    if self.resilience is None:
                        opened = await self.provider.open_stream(
                            self.client, self.body_request, self.upstream_headers
                        )
                    else:

                        async def attempt(target):
                            async def connect():
                                return await target.provider.open_stream(
                                    self.client,
                                    self.body_request.model_copy(
                                        update={"model": target.upstream_model}
                                    ),
                                    self.upstream_headers,
                                )

                            return (
                                await flow.attempt(target, connect, cleanup)
                                if flow
                                else await connect()
                            )

                        targets = (
                            flow.plan.targets
                            if flow
                            else self.resilience.registry.resolve_chain(self.body_request.model)
                        )
                        opened, breaker, permit = await call_upstream(
                            targets,
                            self.resilience.breakers,
                            self.resilience.policy,
                            deadline,
                            attempt,
                        )
                    cleanup.push_async_callback(opened.close)
                    if reservation is not None:
                        reservation.opened = True
                    if flow is not None:
                        capture = StreamCapture(flow, reservation)
                    opened.stats.limit_content(
                        opened.first_frame, MAX_CACHE_BYTES if capture and capture.cacheable else 0
                    )
                    frames = _bounded_sse_stream(
                        opened, self.settings.stream_queue_maxsize, on_error
                    )
                    cleanup.push_async_callback(frames.aclose)
                    await StreamingResponse(
                        frames,
                        media_type="text/event-stream",
                        headers={**stream_headers, **(flow.headers() if flow else {})},
                    ).stream_response(tracked_send)
                    if breaker is not None and permit is not None and stream_error is None:
                        breaker.record_success(permit)
                        permit = None

            if final_message is not None:
                await writeback.aclose()
                try:
                    with anyio.move_on_after(self.settings.timeout_write):
                        await send(final_message)
                except OSError:
                    # The client may close after the last SSE event.
                    pass
        except GATEWAY_ERRORS as exc:
            if permit is not None and stream_error is None:
                stream_error = exc
            if flow is not None:
                flow.observation.error_type = type(exc).__name__
            if not headers_sent:
                response = _upstream_failure(exc)
                if flow is not None:
                    response.headers.update(flow.headers())
                await response(scope, receive, send)
            else:
                with anyio.move_on_after(self.settings.timeout_write):
                    body = b"" if capture is not None and capture.done else _stream_error(exc)
                    await send({"type": "http.response.body", "body": body})
        finally:
            if opened is not None:
                usage = opened.stats.usage
                if reservation is not None and usage is not None:
                    reservation.actual_tokens = usage.total_tokens
                if capture is not None:
                    capture.finish(usage)
            if flow is not None and stream_error is not None:
                flow.observation.error_type = type(stream_error).__name__
            if breaker is not None and permit is not None:
                if stream_error is not None and counts_as_failure(stream_error):
                    breaker.record_failure(permit)
                else:
                    breaker.release(permit)


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
async def metrics(request: Request):
    state = request.app.state
    if not state.settings.metrics_enabled:
        return Response(status_code=404)
    return Response(
        state.metrics.render(),
        headers={"Content-Type": CONTENT_TYPE_LATEST},
    )


@app.post("/v1/chat/completions")
async def chat_completions(body: ChatCompletionRequest, request: Request):
    state = request.app.state
    settings: Settings = state.settings
    client: httpx.AsyncClient = state.http_client
    resilience: GatewayResilience = state.resilience
    extra_headers = _extract_passthrough_headers(request)
    observation = getattr(request.state, "observation", None) or RequestObservation(
        trace_id_var.get(), tenant_hash=tenant_key(request.headers)
    )
    observation.requested_model = body.model
    observation.stream = body.stream
    flow = RequestFlow(state.router, state.cache, state.metrics, observation)
    if body.stream:
        return ProxyStreamResponse(
            state.registry.resolve(body.model),
            client,
            body,
            extra_headers,
            settings,
            resilience,
            request.headers,
            flow,
        )

    response = Response(status_code=499)
    async with _cancel_on_disconnect(request.receive):
        async with AsyncExitStack() as settlement:
            try:
                deadline = asyncio.get_running_loop().time() + settings.timeout_total
                async with asyncio.timeout_at(deadline):
                    reservation = await resilience.reserve(body, request.headers, settlement)
                    await flow.prepare(body, request.headers, resilience)
                    if flow.lookup.entry is not None:
                        if reservation is not None:
                            reservation.actual_tokens = 0
                        result = flow.lookup.entry.response()
                    else:

                        async def attempt(target):
                            return await flow.attempt(
                                target,
                                lambda: target.provider.chat_completion(
                                    client,
                                    body.model_copy(update={"model": target.upstream_model}),
                                    extra_headers,
                                ),
                            )

                        result, breaker, permit = await call_upstream(
                            flow.plan.targets,
                            resilience.breakers,
                            resilience.policy,
                            deadline,
                            attempt,
                        )
                        breaker.record_success(permit)
                        if reservation is not None:
                            await resilience.record_completion(reservation, result)
                        flow.report_usage(result.usage)
                    observation.output()
                    response = JSONResponse(
                        content=result.model_dump(exclude_none=True),
                        headers=flow.headers(),
                    )
                if flow.can_store:
                    await flow.store(CachedCompletion.from_response(result))
            except GATEWAY_ERRORS as exc:
                observation.error_type = type(exc).__name__
                response = _upstream_failure(exc)
                response.headers.update(flow.headers())
    return response
