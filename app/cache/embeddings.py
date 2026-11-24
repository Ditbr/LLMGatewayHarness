from __future__ import annotations

import asyncio
import hashlib
import math
import re
import unicodedata
from typing import Protocol

import httpx


class EmbeddingProvider(Protocol):
    async def embed(self, text: str) -> list[float]: ...


def unit_vector(vector: list[float]) -> list[float]:
    norm = math.hypot(*vector)
    if not norm or not math.isfinite(norm):
        return []
    return [value / norm for value in vector]


class HashingNGramEmbedder:
    """Deterministic lexical embeddings for offline approximate matching."""

    def __init__(self, dimensions: int = 256):
        self.dimensions = dimensions

    def _embed(self, text: str) -> list[float]:
        text = unicodedata.normalize("NFKC", text).casefold().strip()
        text = re.sub(r"^(请问|请告诉我|please\s+tell\s+me\s+)", "", text).strip()
        words = re.findall(r"[^\W_]+", text)
        joined = " ".join(words)
        vector = [0.0] * self.dimensions
        for width in (2, 3):
            for start in range(max(0, len(joined) - width + 1)):
                self._add(vector, joined[start : start + width], 1)
        for word in words:
            self._add(vector, "word:" + word, 2)
        return unit_vector(vector)

    def _add(self, vector: list[float], feature: str, weight: float) -> None:
        hashed = hashlib.blake2b(feature.encode(), digest_size=8).digest()
        index = int.from_bytes(hashed, "big") % self.dimensions
        vector[index] += weight if hashed[0] & 1 else -weight

    async def embed(self, text: str) -> list[float]:
        return await asyncio.to_thread(self._embed, text)


class OpenAIEmbeddingProvider:
    def __init__(
        self, client: httpx.AsyncClient, base_url: str, api_key: str, model: str, timeout: float
    ):
        self._client = client
        self._url = base_url.rstrip("/") + "/v1/embeddings"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._model = model
        self._timeout = timeout

    async def embed(self, text: str) -> list[float]:
        response = await self._client.post(
            self._url,
            headers=self._headers,
            json={"model": self._model, "input": text},
            timeout=self._timeout,
        )
        response.raise_for_status()
        return unit_vector([float(value) for value in response.json()["data"][0]["embedding"]])
