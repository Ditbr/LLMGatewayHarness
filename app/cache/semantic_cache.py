from __future__ import annotations

import math
import time
from typing import Protocol

import orjson
from redis.asyncio import Redis

from app.cache.exact_cache import MemoryExactCache, digest
from app.cache.models import CachedCompletion
from app.schemas.openai import ChatCompletionRequest


class SemanticCache(Protocol):
    async def matching(self, scope: str) -> list[tuple[str, bytes]]: ...

    async def put(self, key: str, value: bytes, ttl: int) -> None: ...


def semantic_scope(
    request: ChatCompletionRequest, model: str, tenant: str, encoder: str
) -> tuple[str, str] | None:
    users = [message.content for message in request.messages if message.role == "user"]
    if (
        len(users) != 1
        or not isinstance(users[0], str)
        or any(message.role not in {"user", "system"} for message in request.messages)
        or request.messages[-1].role != "user"
    ):
        return None
    params = request.model_dump(exclude={"messages", "model", "stream", "stream_options"})
    system = [message.content for message in request.messages if message.role == "system"]
    return digest([tenant, model, encoder, system, params]) + ":", users[0]


def best_match(
    vector: list[float], entries: list[tuple[str, bytes]], threshold: float
) -> tuple[CachedCompletion, float] | None:
    best = None
    score = threshold
    for _, payload in entries:
        try:
            data = orjson.loads(payload)
            candidate = data["vector"]
            if len(candidate) != len(vector):
                continue
            similarity = math.fsum(left * right for left, right in zip(vector, candidate))
            if similarity >= score:
                best = CachedCompletion.model_validate(data["completion"])
                score = min(1.0, similarity)
        except (ValueError, KeyError, TypeError):
            continue
    return (best, score) if best is not None else None


class MemorySemanticCache(MemoryExactCache):
    pass


# One bounded index shared across partitions. Entry TTL lives in Redis itself.
_SEMANTIC_PUT = """
redis.call('SETEX', KEYS[2], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[1], ARGV[3], KEYS[2])
local excess = redis.call('ZCARD', KEYS[1]) - tonumber(ARGV[4])
if excess > 0 then
    local victims = redis.call('ZRANGE', KEYS[1], 0, excess - 1)
    for _, key in ipairs(victims) do
        redis.call('DEL', key)
        redis.call('ZREM', KEYS[1], key)
    end
end
return 1
"""


class RedisSemanticCache:
    prefix = "llmharness:cache:semantic:v1:"

    def __init__(self, client: Redis, max_entries: int):
        self._client = client
        self._put = client.register_script(_SEMANTIC_PUT)
        self._index = self.prefix + "index"
        self._max_entries = max_entries

    async def matching(self, scope: str) -> list[tuple[str, bytes]]:
        members = await self._client.zrevrange(self._index, 0, -1)
        prefix = (self.prefix + scope).encode()
        keys = [key for key in members if key.startswith(prefix)]
        if not keys:
            return []
        values = await self._client.mget(keys)
        return [(key.decode(), value) for key, value in zip(keys, values) if value is not None]

    async def put(self, key: str, value: bytes, ttl: int) -> None:
        await self._put(
            keys=[self._index, self.prefix + key],
            args=[ttl, value, time.time_ns(), self._max_entries],
        )
