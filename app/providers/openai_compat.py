from __future__ import annotations

import asyncio
from typing import AsyncIterator, Dict, Optional

import httpx

from app.providers.base import AbstractProvider, UpstreamError
from app.schemas.openai import ChatCompletionRequest, ChatCompletionResponse


class OpenAICompatProvider(AbstractProvider):
    """Adapter for OpenAI-compatible upstreams (OpenAI, DeepSeek, local Mock)."""

    name = "openai_compat"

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
        if request.stream and "stream_options" not in payload:
            payload["stream_options"] = {"include_usage": True}
        return payload

    async def chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> ChatCompletionResponse:
        url = f"{self.base_url}/v1/chat/completions"
        resp = await client.post(
            url,
            json=self._build_payload(request),
            headers=self._build_headers(extra_headers),
        )
        if resp.status_code != 200:
            raise UpstreamError(resp.status_code, resp.text, provider=self.name)
        return ChatCompletionResponse.model_validate(resp.json())

    async def stream_chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> AsyncIterator[bytes]:
        url = f"{self.base_url}/v1/chat/completions"
        req = client.build_request(
            "POST",
            url,
            json=self._build_payload(request),
            headers=self._build_headers(extra_headers),
        )
        # Enforce TTFT timeout on waiting for upstream response headers
        resp = await asyncio.wait_for(client.send(req, stream=True), timeout=self.ttft_timeout)
        try:
            if resp.status_code != 200:
                body = (await resp.aread()).decode("utf-8", errors="replace")
                raise UpstreamError(resp.status_code, body, provider=self.name)

            async for line in resp.aiter_lines():
                if not line:
                    continue
                if line.startswith("data:") or line.startswith(":"):
                    yield f"{line}\n\n".encode("utf-8")
        except asyncio.CancelledError:
            raise
        finally:
            await resp.aclose()
