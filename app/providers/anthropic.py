from __future__ import annotations

import asyncio
import time
from typing import Any, AsyncIterator, Dict, List, Optional

import httpx
import orjson

from app.providers.base import AbstractProvider, UpstreamError
from app.schemas.openai import (
    ChatCompletionChoice,
    ChatCompletionRequest,
    ChatCompletionResponse,
    ChatMessage,
    Usage,
)

STOP_REASON_MAP = {
    "end_turn": "stop",
    "stop_sequence": "stop",
    "max_tokens": "length",
    "tool_use": "tool_calls",
}


def map_stop_reason(reason: Optional[str]) -> Optional[str]:
    if reason is None:
        return None
    return STOP_REASON_MAP.get(reason, reason)


def openai_to_anthropic_payload(request: ChatCompletionRequest) -> Dict[str, Any]:
    """Convert unified OpenAI request into Anthropic /v1/messages payload."""
    system_parts: List[str] = []
    messages: List[Dict[str, Any]] = []

    for msg in request.messages:
        if msg.role == "system":
            if isinstance(msg.content, str):
                system_parts.append(msg.content)
        else:
            messages.append({"role": msg.role, "content": msg.content})

    payload: Dict[str, Any] = {
        "model": request.model,
        "messages": messages,
        "max_tokens": request.max_tokens or 4096,
        "stream": request.stream,
    }
    if system_parts:
        payload["system"] = "\n".join(system_parts)
    if request.temperature is not None:
        payload["temperature"] = request.temperature
    if request.top_p is not None:
        payload["top_p"] = request.top_p
    if request.stop is not None:
        payload["stop_sequences"] = [request.stop] if isinstance(request.stop, str) else request.stop

    return payload


def _sse_frame(obj: Dict[str, Any]) -> bytes:
    return b"data: " + orjson.dumps(obj) + b"\n\n"


class AnthropicProvider(AbstractProvider):
    """Adapter for Anthropic /v1/messages with OpenAI SSE state-machine conversion."""

    name = "anthropic"

    def __init__(
        self,
        base_url: str,
        api_key: str,
        anthropic_version: str = "2023-06-01",
        ttft_timeout: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.anthropic_version = anthropic_version
        self.ttft_timeout = ttft_timeout

    def _build_headers(self, extra_headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = {
            "x-api-key": self.api_key,
            "anthropic-version": self.anthropic_version,
            "Content-Type": "application/json",
        }
        if extra_headers:
            headers.update(extra_headers)
        return headers

    async def chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> ChatCompletionResponse:
        url = f"{self.base_url}/v1/messages"
        resp = await client.post(
            url,
            json=openai_to_anthropic_payload(request),
            headers=self._build_headers(extra_headers),
        )
        if resp.status_code != 200:
            raise UpstreamError(resp.status_code, resp.text, provider=self.name)

        data = resp.json()
        text_blocks = [
            block.get("text", "")
            for block in data.get("content", [])
            if isinstance(block, dict) and block.get("type") == "text"
        ]
        usage_raw = data.get("usage") or {}
        in_tok = int(usage_raw.get("input_tokens", 0))
        out_tok = int(usage_raw.get("output_tokens", 0))

        return ChatCompletionResponse(
            id=data.get("id", f"chatcmpl-{int(time.time())}"),
            created=int(time.time()),
            model=data.get("model", request.model),
            choices=[
                ChatCompletionChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content="".join(text_blocks)),
                    finish_reason=map_stop_reason(data.get("stop_reason")),
                )
            ],
            usage=Usage(
                prompt_tokens=in_tok,
                completion_tokens=out_tok,
                total_tokens=in_tok + out_tok,
            ),
        )

    async def stream_chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> AsyncIterator[bytes]:
        url = f"{self.base_url}/v1/messages"
        req = client.build_request(
            "POST",
            url,
            json=openai_to_anthropic_payload(request),
            headers=self._build_headers(extra_headers),
        )
        resp = await asyncio.wait_for(client.send(req, stream=True), timeout=self.ttft_timeout)
        try:
            if resp.status_code != 200:
                body = (await resp.aread()).decode("utf-8", errors="replace")
                raise UpstreamError(resp.status_code, body, provider=self.name)

            created = int(time.time())
            msg_id = f"chatcmpl-{created}"
            model_name = request.model
            input_tokens = 0
            output_tokens = 0
            include_usage = bool(request.stream_options and request.stream_options.include_usage)

            async for line in resp.aiter_lines():
                if not line or not line.startswith("data:"):
                    continue
                raw_json = line[len("data:") :].strip()
                if not raw_json:
                    continue
                event = orjson.loads(raw_json)
                event_type = event.get("type")

                if event_type == "message_start":
                    message = event.get("message") or {}
                    msg_id = message.get("id", msg_id)
                    model_name = message.get("model", model_name)
                    usage = message.get("usage") or {}
                    input_tokens = int(usage.get("input_tokens", 0))
                    yield _sse_frame(
                        {
                            "id": msg_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {"role": "assistant", "content": ""},
                                    "finish_reason": None,
                                }
                            ],
                            "usage": None,
                        }
                    )
                elif event_type == "content_block_delta":
                    delta = event.get("delta") or {}
                    if delta.get("type") == "text_delta":
                        text = delta.get("text", "")
                        yield _sse_frame(
                            {
                                "id": msg_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model_name,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {"content": text},
                                        "finish_reason": None,
                                    }
                                ],
                                "usage": None,
                            }
                        )
                elif event_type == "message_delta":
                    delta = event.get("delta") or {}
                    usage = event.get("usage") or {}
                    if "output_tokens" in usage:
                        output_tokens = int(usage["output_tokens"])
                    finish_reason = map_stop_reason(delta.get("stop_reason"))
                    yield _sse_frame(
                        {
                            "id": msg_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {},
                                    "finish_reason": finish_reason,
                                }
                            ],
                            "usage": None,
                        }
                    )
                elif event_type == "message_stop":
                    if include_usage:
                        yield _sse_frame(
                            {
                                "id": msg_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": model_name,
                                "choices": [],
                                "usage": {
                                    "prompt_tokens": input_tokens,
                                    "completion_tokens": output_tokens,
                                    "total_tokens": input_tokens + output_tokens,
                                },
                            }
                        )
                    yield b"data: [DONE]\n\n"
                    return
        except asyncio.CancelledError:
            raise
        finally:
            await resp.aclose()
