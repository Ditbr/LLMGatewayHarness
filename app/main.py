from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack, asynccontextmanager
from typing import AsyncGenerator, Dict, Optional, Union

import anyio
import httpx
import orjson
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.config import Settings, get_settings
from app.observability.context import new_trace_id, trace_id_var
from app.providers.base import AbstractProvider, OpenedStream, UpstreamError
from app.providers.registry import ProviderRegistry
from app.schemas.openai import ChatCompletionRequest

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
    app.state.settings = settings
    app.state.http_client = httpx.AsyncClient(limits=limits, timeout=timeout)
    app.state.registry = ProviderRegistry(settings)
    logger.info(
        "Gateway started (max_connections=%d, read_timeout=%.1fs, ttft_timeout=%.1fs)",
        settings.http_max_connections,
        settings.timeout_read,
        settings.timeout_ttft,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()
        logger.info("Gateway stopped and HTTPX connection pool closed.")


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


def _upstream_failure(exc: Exception) -> JSONResponse:
    if isinstance(exc, UpstreamError):
        return JSONResponse(
            {"detail": {"provider": exc.provider, "message": exc.message}},
            status_code=exc.status_code,
        )
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, httpx.TimeoutException)):
        return JSONResponse({"detail": "Upstream request timed out"}, status_code=504)
    return JSONResponse({"detail": f"Upstream connection error: {exc}"}, status_code=502)


async def _bounded_sse_stream(opened: OpenedStream, maxsize: int) -> AsyncGenerator[bytes, None]:
    queue: asyncio.Queue[Optional[Union[bytes, Exception]]] = asyncio.Queue(maxsize=maxsize)

    async def produce() -> None:
        try:
            async for frame in opened.frames:
                await queue.put(frame)
        except Exception as exc:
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
    ):
        super().__init__()
        self.provider = provider
        self.client = client
        self.body_request = body
        self.upstream_headers = headers
        self.settings = settings

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async with anyio.create_task_group() as group:

            async def watch_disconnect() -> None:
                while (await receive())["type"] != "http.disconnect":
                    pass
                group.cancel_scope.cancel()

            group.start_soon(watch_disconnect)
            try:
                await self._proxy(scope, receive, send)
            finally:
                group.cancel_scope.cancel()

    async def _proxy(self, scope: Scope, receive: Receive, send: Send) -> None:
        headers_sent = False

        async def tracked_send(message: Message) -> None:
            nonlocal headers_sent
            await send(message)
            if message["type"] == "http.response.start":
                headers_sent = True

        try:
            with anyio.fail_after(self.settings.timeout_total):
                async with AsyncExitStack() as cleanup:
                    opened = await self.provider.open_stream(
                        self.client,
                        self.body_request,
                        self.upstream_headers,
                    )
                    cleanup.push_async_callback(opened.close)
                    frames = _bounded_sse_stream(opened, self.settings.stream_queue_maxsize)
                    cleanup.push_async_callback(frames.aclose)
                    response = StreamingResponse(
                        frames,
                        media_type="text/event-stream",
                        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
                    )
                    await response.stream_response(tracked_send)
        except (UpstreamError, TimeoutError, httpx.RequestError) as exc:
            if not headers_sent:
                await _upstream_failure(exc)(scope, receive, send)
            else:
                # Headers have been sent. Bound the final write for a stalled reader.
                with anyio.move_on_after(self.settings.timeout_write):
                    await send({"type": "http.response.body", "body": _stream_error(exc)})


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

    if body.stream:
        return ProxyStreamResponse(provider, client, body, extra_headers, settings)

    try:
        result = await asyncio.wait_for(
            provider.chat_completion(client=client, request=body, extra_headers=extra_headers),
            timeout=settings.timeout_total,
        )
        return JSONResponse(content=result.model_dump(exclude_none=True))
    except (UpstreamError, asyncio.TimeoutError, httpx.RequestError) as exc:
        return _upstream_failure(exc)
