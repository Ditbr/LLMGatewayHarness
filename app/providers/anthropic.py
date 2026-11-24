from __future__ import annotations

import time
from typing import Any, AsyncGenerator, Dict, List, Optional

import httpx
import orjson
from pydantic import BaseModel

from app.providers.base import AbstractProvider, StreamStats, UpstreamError, sse_events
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
        payload["stop_sequences"] = (
            [request.stop] if isinstance(request.stop, str) else request.stop
        )

    return payload


def _sse_frame(obj: Dict[str, Any]) -> bytes:
    return b"data: " + orjson.dumps(obj) + b"\n\n"


class _AnthropicContentBlock(BaseModel):
    type: str
    text: Optional[str] = None


class _AnthropicUsage(BaseModel):
    input_tokens: int
    output_tokens: int


class _AnthropicMessage(BaseModel):
    id: str
    model: str
    content: List[_AnthropicContentBlock]
    stop_reason: Optional[str]
    usage: _AnthropicUsage


class AnthropicProvider(AbstractProvider):
    """Adapter for Anthropic /v1/messages with OpenAI SSE state-machine conversion."""

    name = "anthropic"
    path = "/v1/messages"
    _build_payload = staticmethod(openai_to_anthropic_payload)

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
        url = self.base_url + self.path
        resp = await client.post(
            url,
            json=openai_to_anthropic_payload(request),
            headers=self._build_headers(extra_headers),
        )
        if resp.status_code != 200:
            raise UpstreamError(
                resp.status_code, resp.text, self.name, resp.headers.get("Retry-After")
            )

        try:
            data = _AnthropicMessage.model_validate_json(resp.content)
            text = "".join(block.text for block in data.content if block.type == "text")
        except (ValueError, TypeError) as exc:
            raise UpstreamError(502, "Invalid upstream response payload", self.name) from exc

        in_tok = data.usage.input_tokens
        out_tok = data.usage.output_tokens
        return ChatCompletionResponse(
            id=data.id,
            created=int(time.time()),
            model=data.model,
            choices=[
                ChatCompletionChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content=text),
                    finish_reason=map_stop_reason(data.stop_reason),
                )
            ],
            usage=Usage(
                prompt_tokens=in_tok,
                completion_tokens=out_tok,
                total_tokens=in_tok + out_tok,
            ),
        )

    async def _frames(
        self,
        response: httpx.Response,
        request: ChatCompletionRequest,
        stats: StreamStats,
    ) -> AsyncGenerator[bytes, None]:
        created = int(time.time())
        msg_id = f"chatcmpl-{created}"
        model_name = request.model
        input_tokens = output_tokens = 0

        def chunk(choices: List[Dict[str, Any]], usage: Optional[Usage] = None) -> bytes:
            return _sse_frame(
                {
                    "id": msg_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model_name,
                    "choices": choices,
                    "usage": usage.model_dump() if usage is not None else None,
                }
            )

        started = False
        async for field, data in sse_events(response):
            if field == "comment":
                continue
            event = self._event(data)
            event_type = event.get("type")
            finish_reason = None
            if not started and event_type in {
                "content_block_delta",
                "message_delta",
                "message_stop",
            }:
                raise UpstreamError(502, "Missing Anthropic message_start", self.name)
            if event_type == "message_start":
                started = True
                message = event["message"]
                msg_id = message.get("id", msg_id)
                model_name = message.get("model", model_name)
                usage = message.get("usage") or {}
                input_tokens = int(usage.get("input_tokens", 0))
                output_tokens = int(usage.get("output_tokens", 0))
                delta = {"role": "assistant", "content": ""}
            elif event_type == "content_block_delta":
                block = event["delta"]
                if block.get("type") != "text_delta":
                    continue
                delta = {"content": block["text"]}
            elif event_type == "message_delta":
                output_tokens = int((event.get("usage") or {}).get("output_tokens", output_tokens))
                finish_reason = map_stop_reason(event["delta"].get("stop_reason"))
                stats.usage = Usage(
                    prompt_tokens=input_tokens,
                    completion_tokens=output_tokens,
                    total_tokens=input_tokens + output_tokens,
                )
                delta = {}
            elif event_type == "message_stop":
                if request.stream_options and request.stream_options.include_usage:
                    yield chunk([], stats.usage)
                yield b"data: [DONE]\n\n"
                return
            else:
                continue
            yield chunk([{"index": 0, "delta": delta, "finish_reason": finish_reason}])
        raise UpstreamError(502, "Anthropic stream ended before message_stop", self.name)
