from __future__ import annotations

from typing import AsyncGenerator, Dict, Optional

import httpx

from app.providers.base import AbstractProvider, StreamStats, UpstreamError, sse_events
from app.schemas.openai import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
    Usage,
)
from app.schemas.sse import SSE_DONE, StreamFrame


class OpenAICompatProvider(AbstractProvider):
    """Adapter for OpenAI-compatible upstreams (OpenAI, DeepSeek, local Mock)."""

    name = "openai_compat"
    path = "/v1/chat/completions"

    def __init__(
        self,
        base_url: str,
        api_key: str,
        ttft_timeout: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.ttft_timeout = ttft_timeout

    def _build_headers(self, extra_headers: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        if extra_headers:
            headers.update(extra_headers)
        return headers

    def _build_payload(self, request: ChatCompletionRequest) -> Dict[str, object]:
        payload = request.model_dump(exclude_none=True)
        # Ensure streaming responses include usage statistics for TPM accounting
        if request.stream:
            payload["stream_options"] = {"include_usage": True}
        return payload

    async def chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> ChatCompletionResponse:
        url = self.base_url + self.path
        resp = await client.post(
            url,
            json=self._build_payload(request),
            headers=self._build_headers(extra_headers),
        )
        if resp.status_code != 200:
            raise UpstreamError(
                resp.status_code, resp.text, self.name, resp.headers.get("Retry-After")
            )
        try:
            return ChatCompletionResponse.model_validate(resp.json())
        except ValueError as exc:
            raise UpstreamError(502, "Invalid upstream response payload", self.name) from exc

    async def _frames(
        self,
        response: httpx.Response,
        request: ChatCompletionRequest,
        stats: StreamStats,
    ) -> AsyncGenerator[bytes, None]:
        include_usage = bool(request.stream_options and request.stream_options.include_usage)
        started = False
        async for field, data in sse_events(response):
            if field == "comment":
                if started:
                    yield (data + "\n\n").encode()
                continue
            if data == "[DONE]":
                if not started:
                    raise UpstreamError(
                        502, "OpenAI stream ended before the first chunk", self.name
                    )
                yield SSE_DONE
                return
            event = self._event(data)
            if not started:
                ChatCompletionChunk.model_validate(event)
            if not isinstance(event.get("choices"), list):
                raise UpstreamError(502, "Missing choices in OpenAI stream", self.name)
            if event.get("usage") is not None:
                stats.usage = Usage.model_validate(event["usage"])
                if not include_usage and not event["choices"]:
                    continue
            # Prefix each line when forwarding a multi-line data field.
            started = True
            wire = ("data: " + data.replace("\n", "\ndata: ") + "\n\n").encode()
            yield StreamFrame(wire, stats.frame_metadata(event))
        raise UpstreamError(502, "OpenAI stream ended before [DONE]", self.name)
