from __future__ import annotations

import hashlib
import random
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Protocol

import orjson
from redis.asyncio import Redis

from app.schemas.openai import ChatCompletionRequest

EXACT_PREFIX = "llmharness:cache:exact:v1:"


def digest(data: object) -> str:
    return hashlib.sha256(orjson.dumps(data, option=orjson.OPT_SORT_KEYS)).hexdigest()


def exact_key(request: ChatCompletionRequest, routed_model: str, tenant: str) -> str:
    params = request.model_dump(exclude={"model", "stream", "stream_options"})
    return EXACT_PREFIX + digest([tenant, routed_model, params])


def jittered_ttl(seconds: int) -> int:
    return max(1, round(seconds * random.uniform(0.9, 1.1)))


class ExactCache(Protocol):
    async def get(self, key: str) -> bytes | None: ...

    async def put(self, key: str, value: bytes, ttl: int) -> None: ...


class MemoryExactCache:
    def __init__(self, max_entries: int, clock: Callable[[], float] = time.monotonic):
        self.max_entries = max_entries
        self._clock = clock
        self._entries: OrderedDict[str, tuple[float, bytes]] = OrderedDict()

    async def get(self, key: str) -> bytes | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        expiry, value = entry
        if expiry <= self._clock():
            del self._entries[key]
            return None
        self._entries.move_to_end(key)
        return value

    async def put(self, key: str, value: bytes, ttl: int) -> None:
        self._entries[key] = (self._clock() + ttl, value)
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)

    async def matching(self, prefix: str) -> list[tuple[str, bytes]]:
        matches = []
        for key in list(self._entries):
            if key.startswith(prefix) and (value := await self.get(key)) is not None:
                matches.append((key, value))
        return matches


class RedisExactCache:
    def __init__(self, client: Redis):
        self._client = client

    async def get(self, key: str) -> bytes | None:
        return await self._client.get(key)

    async def put(self, key: str, value: bytes, ttl: int) -> None:
        await self._client.setex(key, ttl, value)
