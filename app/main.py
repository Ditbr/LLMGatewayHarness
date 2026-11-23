from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator, Dict, Optional, Union

import httpx
import orjson
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.config import Settings, get_settings
from app.observability.context import new_trace_id, trace_id_var
from app.providers.base import AbstractProvider, UpstreamError
from app.providers.registry import ProviderRegistry
from app.schemas.openai import ChatCompletionRequest

logger = logging.getLogger("llm_gateway")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)

_SENTINEL = object()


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
    yield
    await app.state.http_client.aclose()
    logger.info("Gateway stopped and HTTPX connection pool closed.")


app = FastAPI(
    title="LLMGatewayHarness",
    version="0.1.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def trace_id_middleware(request: Request, call_next):
    trace_id = request.headers.get("X-Trace-Id") or new_trace_id()
    token = trace_id_var.set(trace_id)
    try:
        response = await call_next(request)
        response.headers["X-Trace-Id"] = trace_id
        return response
    finally:
        trace_id_var.reset(token)


def _extract_passthrough_headers(request: Request) -> Dict[str, str]:
    """Forward X-Mock-* headers for local fault-injection and latency testing."""
    forwarded: Dict[str, str] = {"X-Trace-Id": trace_id_var.get()}
    for k, v in request.headers.items():
        if k.lower().startswith("x-mock-"):
            forwarded[k] = v
    return forwarded


async def _watch_disconnect(request: Request) -> None:
    while True:
        if await request.is_disconnected():
            return
        await asyncio.sleep(0.15)


async def _bounded_sse_stream(
    provider: AbstractProvider,
    client: httpx.AsyncClient,
    request: Request,
    body: ChatCompletionRequest,
    extra_headers: Dict[str, str],
    settings: Settings,
) -> AsyncIterator[bytes]:
    """Stream SSE frames with bounded-queue backpressure and instant disconnect cancellation."""
    queue: asyncio.Queue[Union[bytes, object, Exception]] = asyncio.Queue(
        maxsize=settings.stream_queue_maxsize
    )

    async def producer() -> None:
        try:
            async for frame in provider.stream_chat_completion(
                client=client,
                request=body,
                extra_headers=extra_headers,
            ):
                await queue.put(frame)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await queue.put(exc)
        finally:
            try:
                queue.put_nowait(_SENTINEL)
            except asyncio.QueueFull:
                pass

    producer_task = asyncio.create_task(producer())
    disconnect_task = asyncio.create_task(_watch_disconnect(request))
    loop = asyncio.get_running_loop()
    deadline = loop.time() + settings.timeout_total

    try:
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                err = {"error": {"message": "Total stream timeout exceeded", "type": "timeout"}}
                yield b"data: " + orjson.dumps(err) + b"\n\n"
                break

            get_task = asyncio.create_task(queue.get())
            done, _ = await asyncio.wait(
                {get_task, disconnect_task},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                get_task.cancel()
                err = {"error": {"message": "Total stream timeout exceeded", "type": "timeout"}}
                yield b"data: " + orjson.dumps(err) + b"\n\n"
                break

            if disconnect_task in done:
                get_task.cancel()
                logger.info("Client disconnected mid-stream [trace_id=%s]", trace_id_var.get())
                break

            item = get_task.result()
            if item is _SENTINEL:
                break
            if isinstance(item, Exception):
                err_msg = item.message if isinstance(item, UpstreamError) else str(item)
                err = {"error": {"message": err_msg, "type": type(item).__name__}}
                yield b"data: " + orjson.dumps(err) + b"\n\n"
                break
            yield item  # type: ignore[misc]
    except asyncio.CancelledError:
        raise
    finally:
        disconnect_task.cancel()
        producer_task.cancel()
        await asyncio.gather(producer_task, disconnect_task, return_exceptions=True)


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
        return StreamingResponse(
            _bounded_sse_stream(
                provider=provider,
                client=client,
                request=request,
                body=body,
                extra_headers=extra_headers,
                settings=settings,
            ),
            media_type="text/event-stream; charset=utf-8",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    try:
        result = await asyncio.wait_for(
            provider.chat_completion(client=client, request=body, extra_headers=extra_headers),
            timeout=settings.timeout_total,
        )
        return JSONResponse(content=result.model_dump(exclude_none=True))
    except UpstreamError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail={"provider": exc.provider, "message": exc.message},
        )
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Upstream request timed out")
    except httpx.TimeoutException as exc:
        raise HTTPException(status_code=504, detail=f"Upstream network timeout: {exc}")
    except httpx.RequestError as exc:
        raise HTTPException(status_code=502, detail=f"Upstream connection error: {exc}")
