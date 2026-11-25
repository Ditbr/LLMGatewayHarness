from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, AsyncGenerator, AsyncIterator, Dict, Optional, Tuple

import anyio
import httpx
import orjson

from app.schemas.openai import ChatCompletionRequest, ChatCompletionResponse, Usage
from app.schemas.sse import FrameMeta, StreamFrame


class UpstreamError(Exception):
    def __init__(
        self,
        status_code: int,
        message: str,
        provider: str = "unknown",
        retry_after: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.provider = provider
        self.retry_after = retry_after


@dataclass
class StreamStats:
    ttft_seconds: float = 0.0
    usage: Optional[Usage] = None
    content_budget: int | None = None

    def frame_metadata(self, event: dict[str, Any]) -> FrameMeta:
        meta = FrameMeta.from_event(event, retain_text=self.content_budget != 0)
        return self._budget_metadata(meta)

    def limit_content(self, first_frame: bytes, budget: int) -> None:
        self.content_budget = budget
        if isinstance(first_frame, StreamFrame):
            first_frame.meta = self._budget_metadata(first_frame.meta)

    def _budget_metadata(self, meta: FrameMeta) -> FrameMeta:
        if not meta.cacheable_delta:
            self.content_budget = 0
        if self.content_budget is not None:
            if meta.content_bytes > self.content_budget:
                self.content_budget = 0
                return meta.without_text()
            self.content_budget -= meta.content_bytes
        return meta


@dataclass
class OpenedStream:
    first_frame: bytes
    frames: AsyncGenerator[bytes, None]
    stats: StreamStats
    _response: httpx.Response

    async def close(self) -> None:
        with anyio.CancelScope(shield=True):
            try:
                await self.frames.aclose()
            finally:
                await self._response.aclose()


async def sse_events(response: httpx.Response) -> AsyncIterator[Tuple[str, str]]:
    """Assemble complete SSE data events, including multi-line payloads."""
    lines = []
    async for line in response.aiter_lines():
        if not line:
            if lines:
                yield "data", "\n".join(lines)
                lines.clear()
        elif line.startswith(":"):
            yield "comment", line
        elif line == "data" or line.startswith("data:"):
            lines.append(line[5:].removeprefix(" "))


class AbstractProvider(ABC):
    """Providers translate wire data; the shared handshake owns the HTTP response."""

    name: str
    path: str
    base_url: str
    ttft_timeout: float

    @abstractmethod
    def _build_headers(self, extra_headers: Optional[Dict[str, str]]) -> Dict[str, str]:
        raise NotImplementedError

    @abstractmethod
    def _build_payload(self, request: ChatCompletionRequest) -> Dict[str, Any]:
        raise NotImplementedError

    @abstractmethod
    async def chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> ChatCompletionResponse:
        raise NotImplementedError

    @abstractmethod
    def _frames(
        self,
        response: httpx.Response,
        request: ChatCompletionRequest,
        stats: StreamStats,
    ) -> AsyncGenerator[bytes, None]:
        raise NotImplementedError

    def _event(self, data: str) -> Dict[str, Any]:
        try:
            event = orjson.loads(data)
        except orjson.JSONDecodeError as exc:
            raise UpstreamError(502, "Invalid JSON in upstream SSE event", self.name) from exc
        if not isinstance(event, dict):
            raise UpstreamError(502, "Invalid upstream SSE event", self.name)
        if "error" in event:
            raise UpstreamError(502, str(event["error"]), self.name)
        return event

    async def _timed_frames(
        self,
        response: httpx.Response,
        request: ChatCompletionRequest,
        stats: StreamStats,
        read_timeout: Optional[float],
    ) -> AsyncGenerator[bytes, None]:
        source = self._frames(response, request, stats)
        # The caller owns the TTFT deadline until the first yield.
        timeout = None
        try:
            while True:
                with anyio.fail_after(timeout):
                    frame = await source.__anext__()
                timeout = read_timeout
                yield frame
        except StopAsyncIteration:
            return
        except TimeoutError as exc:
            raise httpx.ReadTimeout(
                "Timed out waiting for the next SSE frame", request=response.request
            ) from exc
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise UpstreamError(502, "Malformed upstream SSE event", self.name) from exc
        finally:
            with anyio.CancelScope(shield=True):
                await source.aclose()

    async def open_stream(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> OpenedStream:
        req = client.build_request(
            "POST",
            self.base_url + self.path,
            json=self._build_payload(request),
            headers=self._build_headers(extra_headers),
        )
        # Connect, pool and write retain their own budgets. The first event and
        # subsequent events have separate read budgets, even on the same socket.
        read_timeout = req.extensions["timeout"]["read"]
        req.extensions["timeout"]["read"] = None
        response = None
        stats = StreamStats()
        start = time.monotonic()
        try:
            with anyio.fail_after(self.ttft_timeout):
                response = await client.send(req, stream=True)
                if response.status_code != 200:
                    body = (await response.aread()).decode("utf-8", errors="replace")
                    raise UpstreamError(
                        response.status_code, body, self.name, response.headers.get("Retry-After")
                    )
                frames = self._timed_frames(response, request, stats, read_timeout)
                first = await frames.__anext__()
                stats.ttft_seconds = time.monotonic() - start
        except BaseException:
            if response is not None:
                with anyio.CancelScope(shield=True):
                    await response.aclose()
            raise

        return OpenedStream(first, frames, stats, response)

    async def stream_chat_completion(
        self,
        client: httpx.AsyncClient,
        request: ChatCompletionRequest,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> AsyncIterator[bytes]:
        opened = await self.open_stream(client, request, extra_headers)
        try:
            yield opened.first_frame
            async for frame in opened.frames:
                yield frame
        finally:
            await opened.close()
