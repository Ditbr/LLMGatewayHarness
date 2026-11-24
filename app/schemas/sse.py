from __future__ import annotations

from typing import Any

import orjson

SSE_DONE = b"data: [DONE]\n\n"


class StreamFrame(bytes):
    """Wire bytes carrying the already decoded server-side event."""

    event: dict[str, Any]

    def __new__(cls, wire: bytes, event: dict[str, Any]) -> StreamFrame:
        frame = super().__new__(cls, wire)
        frame.event = event
        return frame

    @classmethod
    def from_event(cls, event: dict[str, Any]) -> StreamFrame:
        return cls(b"data: " + orjson.dumps(event) + b"\n\n", event)
