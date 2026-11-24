from __future__ import annotations

import asyncio
import hashlib
import os
import tempfile
from pathlib import Path
from threading import Lock

import orjson
import tiktoken

from app.schemas.openai import ChatCompletionRequest

# tiktoken stores its cl100k_base vocabulary under the SHA-1 of this URL.
_ENCODING_URL = "https://openaipublic.blob.core.windows.net/encodings/cl100k_base.tiktoken"
_ENCODING_SHA256 = "223921b76ee99bde995b7ff738513eef100fb51d18c93597a113bcffe865b2a7"


def _cached_encoding() -> tiktoken.Encoding | None:
    directory = os.getenv(
        "TIKTOKEN_CACHE_DIR",
        os.getenv("DATA_GYM_CACHE_DIR", str(Path(tempfile.gettempdir()) / "data-gym-cache")),
    )
    key = hashlib.sha1(_ENCODING_URL.encode()).hexdigest()
    try:
        if (
            directory
            and hashlib.sha256((Path(directory) / key).read_bytes()).hexdigest() == _ENCODING_SHA256
        ):
            return tiktoken.get_encoding("cl100k_base")
    except (OSError, ValueError):
        pass
    return None


def estimate_bytes(size: int) -> int:
    return (size + 3) // 4


class TokenCounter:
    """Use cached BPE data when available and estimate offline otherwise."""

    def __init__(self) -> None:
        self._load_lock = Lock()
        self._loaded = False
        self._encoding: tiktoken.Encoding | None = None

    def _count(self, text: str) -> int:
        if not self._loaded:
            with self._load_lock:
                if not self._loaded:
                    self._encoding = _cached_encoding()
                    self._loaded = True
        if self._encoding is None:
            return estimate_bytes(len(text.encode("utf-8")))
        return len(self._encoding.encode_ordinary(text))

    def _prompt(self, request: ChatCompletionRequest) -> int:
        return 3 + sum(
            3 + self._count(message.role) + self._count(_content_text(message.content))
            for message in request.messages
        )

    async def prompt(self, request: ChatCompletionRequest) -> int:
        return await asyncio.to_thread(self._prompt, request)

    async def content(self, content: str | list[dict]) -> int:
        return await asyncio.to_thread(lambda: self._count(_content_text(content)))


def _content_text(content: str | list[dict]) -> str:
    return content if isinstance(content, str) else orjson.dumps(content).decode()
