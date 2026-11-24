from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import contextmanager
from typing import Any, AsyncIterator, Dict, List

import orjson
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

logger = logging.getLogger("mock_upstream")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)

app = FastAPI(title="Mock LLM Upstream", version="0.1.0")


_stats = {"active_streams": 0, "completed_streams": 0, "cancelled_streams": 0}


@contextmanager
def _track_stream():
    _stats["active_streams"] += 1
    try:
        yield
    except (asyncio.CancelledError, GeneratorExit):
        _stats["cancelled_streams"] += 1
        raise
    else:
        _stats["completed_streams"] += 1
    finally:
        _stats["active_streams"] -= 1


@app.get("/mock/stats")
async def stream_stats() -> Dict[str, int]:
    return _stats.copy()


def _parse_int_header(request: Request, name: str, default: int) -> int:
    raw = request.headers.get(name)
    if raw is None:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        return default


def _mock_tokens(request: Request, prompt_preview: str) -> List[str]:
    base = [
        "你好，",
        "这是 ",
        "Mock ",
        "Upstream ",
        "生成的",
        "流式",
        "测试",
        "响应：",
        prompt_preview[:24] or "empty",
        "。",
    ]
    count = min(1000, _parse_int_header(request, "X-Mock-Chunk-Count", len(base)))
    size = min(65536, _parse_int_header(request, "X-Mock-Chunk-Bytes", 0))
    if size:
        # Fixed-size ASCII deltas let a slow reader exceed the socket buffer.
        return ["x" * size] * count
    return [base[i % len(base)] for i in range(count)]


def _extract_last_user_text(messages: List[Dict[str, Any]]) -> str:
    for msg in reversed(messages):
        if msg.get("role") == "user":
            content = msg.get("content", "")
            if isinstance(content, str):
                return content
    return ""


@app.get("/healthz")
async def healthz(request: Request, response: Response) -> Dict[str, str]:
    response.headers["X-Trace-Id"] = request.headers.get("X-Trace-Id") or uuid.uuid4().hex[:16]
    return {"status": "ok", "service": "mock_upstream"}


@app.post("/v1/chat/completions")
async def mock_openai_chat(request: Request):
    """Simulate OpenAI / DeepSeek /v1/chat/completions (non-streaming & SSE)."""
    body = await request.json()
    trace_id = request.headers.get("X-Trace-Id", "-")
    status_override = _parse_int_header(
        request, "X-Mock-OpenAI-Status", _parse_int_header(request, "X-Mock-Status", 200)
    )
    ttft_ms = _parse_int_header(
        request, "X-Mock-OpenAI-TTFT-Ms", _parse_int_header(request, "X-Mock-TTFT-Ms", 150)
    )
    interval_ms = _parse_int_header(request, "X-Mock-Chunk-Interval-Ms", 60)
    stall_after = _parse_int_header(request, "X-Mock-Stall-After", 0)
    stall_seconds = _parse_int_header(request, "X-Mock-Stall-Seconds", 30)

    if status_override != 200:
        return JSONResponse(
            status_code=status_override,
            content={
                "error": {"message": f"Injected mock error {status_override}", "type": "mock_error"}
            },
        )

    model = body.get("model", "gpt-4o-mini")
    stream = bool(body.get("stream", False))
    include_usage = bool((body.get("stream_options") or {}).get("include_usage", False))
    tokens = _mock_tokens(request, _extract_last_user_text(body.get("messages", [])))
    created = int(time.time())
    chat_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"

    if not stream:
        if ttft_ms:
            await asyncio.sleep(ttft_ms / 1000.0)
        full_text = "".join(tokens)
        return JSONResponse(
            content={
                "id": chat_id,
                "object": "chat.completion",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": full_text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 12,
                    "completion_tokens": len(tokens),
                    "total_tokens": 12 + len(tokens),
                },
            }
        )

    async def event_stream() -> AsyncIterator[bytes]:
        logger.info("[OpenAI] start stream id=%s trace_id=%s", chat_id, trace_id)
        with _track_stream():
            if ttft_ms:
                await asyncio.sleep(ttft_ms / 1000.0)

            first_chunk = {
                "id": chat_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"role": "assistant", "content": ""},
                        "finish_reason": None,
                    }
                ],
                "usage": None,
            }
            yield b"data: " + orjson.dumps(first_chunk) + b"\n\n"

            for idx, tok in enumerate(tokens, start=1):
                if stall_after and idx == stall_after:
                    logger.info(
                        "[OpenAI] stalling for %ds at chunk %d id=%s", stall_seconds, idx, chat_id
                    )
                    await asyncio.sleep(stall_seconds)
                chunk = {
                    "id": chat_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {"content": tok}, "finish_reason": None}],
                    "usage": None,
                }
                logger.info("[OpenAI] emit chunk %d/%d id=%s", idx, len(tokens), chat_id)
                yield b"data: " + orjson.dumps(chunk) + b"\n\n"
                if interval_ms:
                    await asyncio.sleep(interval_ms / 1000.0)

            finish_chunk = {
                "id": chat_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": None,
            }
            yield b"data: " + orjson.dumps(finish_chunk) + b"\n\n"

            if include_usage:
                usage_chunk = {
                    "id": chat_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": 12,
                        "completion_tokens": len(tokens),
                        "total_tokens": 12 + len(tokens),
                    },
                }
                yield b"data: " + orjson.dumps(usage_chunk) + b"\n\n"

            yield b"data: [DONE]\n\n"
            logger.info("[OpenAI] finished stream id=%s", chat_id)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream; charset=utf-8",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/v1/messages")
async def mock_anthropic_messages(request: Request):
    """Simulate Anthropic /v1/messages (non-streaming & SSE)."""
    body = await request.json()
    trace_id = request.headers.get("X-Trace-Id", "-")
    status_override = _parse_int_header(
        request, "X-Mock-Anthropic-Status", _parse_int_header(request, "X-Mock-Status", 200)
    )
    ttft_ms = _parse_int_header(
        request, "X-Mock-Anthropic-TTFT-Ms", _parse_int_header(request, "X-Mock-TTFT-Ms", 150)
    )
    interval_ms = _parse_int_header(request, "X-Mock-Chunk-Interval-Ms", 60)

    stall_after = _parse_int_header(request, "X-Mock-Stall-After", 0)
    stall_seconds = _parse_int_header(request, "X-Mock-Stall-Seconds", 30)

    if status_override != 200:
        return JSONResponse(
            status_code=status_override,
            content={
                "type": "error",
                "error": {
                    "type": "mock_error",
                    "message": f"Injected mock error {status_override}",
                },
            },
        )

    model = body.get("model", "claude-3-5-sonnet-20241022")
    stream = bool(body.get("stream", False))
    tokens = _mock_tokens(request, _extract_last_user_text(body.get("messages", [])))
    msg_id = f"msg_{uuid.uuid4().hex[:12]}"

    if not stream:
        if ttft_ms:
            await asyncio.sleep(ttft_ms / 1000.0)
        return JSONResponse(
            content={
                "id": msg_id,
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": [{"type": "text", "text": "".join(tokens)}],
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {"input_tokens": 14, "output_tokens": len(tokens)},
            }
        )

    async def event_stream() -> AsyncIterator[bytes]:
        logger.info("[Anthropic] start stream id=%s trace_id=%s", msg_id, trace_id)
        with _track_stream():
            if ttft_ms:
                await asyncio.sleep(ttft_ms / 1000.0)

            start_event = {
                "type": "message_start",
                "message": {
                    "id": msg_id,
                    "type": "message",
                    "role": "assistant",
                    "content": [],
                    "model": model,
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {"input_tokens": 14, "output_tokens": 1},
                },
            }
            yield b"event: message_start\ndata: " + orjson.dumps(start_event) + b"\n\n"

            block_start = {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            }
            yield b"event: content_block_start\ndata: " + orjson.dumps(block_start) + b"\n\n"

            for idx, tok in enumerate(tokens, start=1):
                if stall_after and idx == stall_after:
                    await asyncio.sleep(stall_seconds)
                delta_event = {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "text_delta", "text": tok},
                }
                logger.info("[Anthropic] emit chunk %d/%d id=%s", idx, len(tokens), msg_id)
                yield b"event: content_block_delta\ndata: " + orjson.dumps(delta_event) + b"\n\n"
                if interval_ms:
                    await asyncio.sleep(interval_ms / 1000.0)

            yield (
                b"event: content_block_stop\ndata: "
                + orjson.dumps({"type": "content_block_stop", "index": 0})
                + b"\n\n"
            )

            msg_delta = {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                "usage": {"output_tokens": len(tokens)},
            }
            yield b"event: message_delta\ndata: " + orjson.dumps(msg_delta) + b"\n\n"
            yield b"event: message_stop\ndata: " + orjson.dumps({"type": "message_stop"}) + b"\n\n"
            logger.info("[Anthropic] finished stream id=%s", msg_id)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream; charset=utf-8",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
