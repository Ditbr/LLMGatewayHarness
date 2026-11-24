from __future__ import annotations

import math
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


# Index members expire on Redis server time, independent of the gateway's clock.
_INDEX_CLOCK = """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
"""

_SEMANTIC_PUT = (
    _INDEX_CLOCK
    + """
local expiry = now + tonumber(ARGV[1]) * 1000
redis.call('SET', KEYS[2], ARGV[2], 'PXAT', expiry)
redis.call('ZADD', KEYS[1], expiry, KEYS[2])
local excess = redis.call('ZCARD', KEYS[1]) - tonumber(ARGV[3])
if excess > 0 then
    local victims = redis.call('ZRANGE', KEYS[1], 0, excess - 1)
    for _, key in ipairs(victims) do
        redis.call('DEL', key)
        redis.call('ZREM', KEYS[1], key)
    end
end
local latest = redis.call('ZREVRANGE', KEYS[1], 0, 0, 'WITHSCORES')
redis.call('PEXPIREAT', KEYS[1], tonumber(latest[2]) + 60000)
return 1
"""
)

_SEMANTIC_FIND = (
    _INDEX_CLOCK
    + """
return redis.call('ZREVRANGE', KEYS[1], 0, -1)
"""
)


class RedisSemanticCache:
    prefix = "llmharness:cache:semantic:v2:"

    def __init__(self, client: Redis, max_entries: int):
        self._client = client
        self._put = client.register_script(_SEMANTIC_PUT)
        self._find = client.register_script(_SEMANTIC_FIND)
        self._max_entries = max_entries

    def _scope_prefix(self, scope: str) -> str:
        return f"{self.prefix}{{{scope}}}:"

    async def matching(self, scope: str) -> list[tuple[str, bytes]]:
        keys = await self._find(keys=[self._scope_prefix(scope) + "index"])
        if not keys:
            return []
        values = await self._client.mget(keys)
        return [(key.decode(), value) for key, value in zip(keys, values) if value is not None]

    async def put(self, key: str, value: bytes, ttl: int) -> None:
        scope, separator, item = key.rpartition(":")
        prefix = self._scope_prefix(scope + separator)
        await self._put(
            keys=[prefix + "index", prefix + "entry:" + item],
            args=[ttl, value, self._max_entries],
        )
