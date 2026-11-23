from __future__ import annotations

from abc import ABC, abstractmethod
from typing import AsyncIterator, Dict, Optional

import httpx

from app.schemas.openai import ChatCompletionRequest, ChatCompletionResponse


class UpstreamError(Exception):
    """Normalized error raised when an upstream LLM provider returns a non-200 response."""

    def __init__(self, status_code: int, message: str, provider: str = "unknown") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.provider = provider


class AbstractProvider(ABC):
    """Unified upstream provider interface for non-streaming and SSE streaming calls."""

    name: str = "base"

    @abstractmethod
    async def chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> ChatCompletionResponse:
        raise NotImplementedError

    @abstractmethod
    async def stream_chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> AsyncIterator[bytes]:
        """Yield OpenAI-compatible SSE frames (each ending with '\\n\\n')."""
        raise NotImplementedError
        yield b""  # pragma: no cover
