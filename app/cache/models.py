from __future__ import annotations

import time
from collections.abc import AsyncIterator
from uuid import uuid4

from pydantic import BaseModel, Field

from app.schemas.openai import ChatCompletionChoice, ChatCompletionResponse, ChatMessage, Usage
from app.schemas.sse import SSE_DONE, StreamFrame


class CachedCompletion(BaseModel):
    content: str
    model: str
    finish_reason: str | None
    prompt_tokens: int = 0
    completion_tokens: int = 0
    created_at: int = Field(default_factory=lambda: int(time.time()))
    has_usage: bool = True

    @property
    def usage(self) -> Usage | None:
        if not self.has_usage:
            return None
        return Usage(
            prompt_tokens=self.prompt_tokens,
            completion_tokens=self.completion_tokens,
            total_tokens=self.prompt_tokens + self.completion_tokens,
        )

    @classmethod
    def from_response(cls, result: ChatCompletionResponse) -> CachedCompletion | None:
        if len(result.choices) != 1:
            return None
        choice = result.choices[0]
        if (
            choice.index != 0
            or choice.message.role != "assistant"
            or not isinstance(choice.message.content, str)
            or choice.finish_reason not in {"stop", "length"}
        ):
            return None
        return cls.from_text(
            choice.message.content, result.model, choice.finish_reason, result.usage
        )

    @classmethod
    def from_text(
        cls, content: str, model: str, reason: str, usage: Usage | None
    ) -> CachedCompletion:
        return cls(
            content=content,
            model=model,
            finish_reason=reason,
            has_usage=usage is not None,
            prompt_tokens=usage.prompt_tokens if usage else 0,
            completion_tokens=usage.completion_tokens if usage else 0,
        )

    def response(self) -> ChatCompletionResponse:
        return ChatCompletionResponse(
            id=_completion_id(),
            created=int(time.time()),
            model=self.model,
            usage=self.usage,
            choices=[
                ChatCompletionChoice(
                    message=ChatMessage(role="assistant", content=self.content),
                    finish_reason=self.finish_reason,
                )
            ],
        )


def _completion_id() -> str:
    return f"chatcmpl-{uuid4().hex}"


async def replay_cached_sse(
    cached: CachedCompletion, include_usage: bool, chunk_size: int
) -> AsyncIterator[bytes]:
    envelope = {
        "id": _completion_id(),
        "created": int(time.time()),
        "object": "chat.completion.chunk",
        "model": cached.model,
    }

    def chunk(delta: dict, reason: str | None = None) -> bytes:
        usage = {"usage": None} if include_usage else {}
        return StreamFrame.from_event(
            {
                **envelope,
                "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
                **usage,
            },
            retain_text=False,
        )

    yield chunk({"role": "assistant", "content": ""})
    for offset in range(0, len(cached.content), chunk_size):
        yield chunk({"content": cached.content[offset : offset + chunk_size]})
    yield chunk({}, cached.finish_reason)
    if include_usage and cached.usage is not None:
        yield StreamFrame.from_event(
            {**envelope, "choices": [], "usage": cached.usage.model_dump()}, retain_text=False
        )
    yield SSE_DONE
