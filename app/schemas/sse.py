from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

import orjson

SSE_DONE = b"data: [DONE]\n\n"


@dataclass(frozen=True, slots=True)
class FrameMeta:
    model: str | None = None
    finish_reason: str | None = None
    content_bytes: int = 0
    output_chunks: int = 0
    cacheable_delta: bool = True
    content_text: str | None = None

    @classmethod
    def from_event(cls, event: dict[str, Any], *, retain_text: bool = True) -> FrameMeta:
        model = event.get("model")
        finish_reason = None
        content_bytes = output_chunks = 0
        content_text = None
        choices = event.get("choices") or []
        cacheable = isinstance(choices, list) and len(choices) <= 1
        if not isinstance(choices, list):
            choices = []
        for choice in choices:
            if not isinstance(choice, dict):
                cacheable = False
                continue
            delta = choice.get("delta") or {}
            if (
                choice.get("index", 0) != 0
                or not isinstance(delta, dict)
                or any(key not in {"role", "content"} for key in delta)
                or choice.get("logprobs") is not None
            ):
                cacheable = False
            if isinstance(delta, dict) and isinstance(text := delta.get("content"), str) and text:
                output_chunks += 1
                content_bytes += len(text) if text.isascii() else len(text.encode("utf-8"))
                if retain_text and cacheable:
                    content_text = text
            if isinstance(reason := choice.get("finish_reason"), str):
                finish_reason = reason
        return cls(
            model if isinstance(model, str) else None,
            finish_reason,
            content_bytes,
            output_chunks,
            cacheable,
            content_text if cacheable else None,
        )

    def without_text(self) -> FrameMeta:
        return self if self.content_text is None else replace(self, content_text=None)


class StreamFrame(bytes):
    """SSE wire bytes carrying only the metadata needed downstream."""

    meta: FrameMeta

    def __new__(cls, wire: bytes, meta: FrameMeta) -> StreamFrame:
        frame = super().__new__(cls, wire)
        frame.meta = meta
        return frame

    @classmethod
    def from_event(
        cls, event: dict[str, Any], meta: FrameMeta | None = None, *, retain_text: bool = True
    ) -> StreamFrame:
        if meta is None:
            meta = FrameMeta.from_event(event, retain_text=retain_text)
        return cls(b"data: " + orjson.dumps(event) + b"\n\n", meta)
