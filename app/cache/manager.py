from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TypeVar

import anyio
import httpx
import orjson
from redis.asyncio import Redis

from app.cache.embeddings import HashingNGramEmbedder, OpenAIEmbeddingProvider
from app.cache.exact_cache import MemoryExactCache, RedisExactCache, digest, exact_key, jittered_ttl
from app.cache.models import CachedCompletion
from app.cache.semantic_cache import (
    MemorySemanticCache,
    RedisSemanticCache,
    best_match,
    semantic_scope,
)
from app.config import Settings
from app.resilience.redis_guard import RedisFailOpenGuard
from app.schemas.openai import ChatCompletionRequest

logger = logging.getLogger(__name__)
T = TypeVar("T")
MAX_CACHE_BYTES = 1024 * 1024


@dataclass
class CacheQuery:
    exact: str
    scope: str | None = None
    vector: list[float] | None = None


@dataclass
class CacheLookupResult:
    status: str
    entry: CachedCompletion | None = None
    similarity: float | None = None
    query: CacheQuery | None = None


class CacheManager:
    def __init__(
        self,
        settings: Settings,
        client: httpx.AsyncClient,
        redis: Redis | None,
        guard: RedisFailOpenGuard | None = None,
    ):
        self.settings = settings
        self.memory_exact = MemoryExactCache(settings.exact_cache_max_entries)
        self.memory_semantic = MemorySemanticCache(settings.semantic_cache_max_entries)
        self.redis_exact = RedisExactCache(redis) if redis is not None else None
        self.redis_semantic = (
            RedisSemanticCache(redis, settings.semantic_cache_max_entries)
            if redis is not None
            else None
        )
        self.embedder = (
            OpenAIEmbeddingProvider(
                client,
                settings.openai_base_url,
                settings.openai_api_key,
                settings.cache_embedding_model,
                settings.timeout_ttft,
            )
            if settings.cache_embedding_backend == "openai"
            else HashingNGramEmbedder()
        )
        self.guard = (
            guard
            if guard is not None
            else RedisFailOpenGuard(settings.redis_degrade_cooldown_seconds)
        )
        self._pending: dict[str, set[asyncio.Event]] = {}

    @contextmanager
    def pending_write(self, key: str) -> Iterator[None]:
        finished = asyncio.Event()
        writers = self._pending.setdefault(key, set())
        writers.add(finished)
        try:
            yield
        finally:
            writers.remove(finished)
            if not writers:
                del self._pending[key]
            finished.set()

    async def _use(
        self, primary: Callable[[], Awaitable[T]] | None, local: Callable[[], Awaitable[T]]
    ) -> T:
        if primary is None:
            return await local()
        return await self.guard.run(primary, local)

    async def lookup(
        self, request: ChatCompletionRequest, model: str, tenant: str, cache_control: str
    ) -> CacheLookupResult:
        directives = {directive.strip().lower() for directive in cache_control.split(",")}
        if (
            not self.settings.cache_enabled
            or "bypass" in directives
            or any(message.role == "tool" for message in request.messages)
            or (request.temperature != 0 and "force" not in directives)
        ):
            return CacheLookupResult("BYPASS")

        query = CacheQuery(exact_key(request, model, tenant))
        if writers := self._pending.get(query.exact):
            # A completed SSE response may still be committing its cache entry.
            with anyio.move_on_after(min(1.0, self.settings.redis_timeout * 3)):
                await asyncio.gather(*(writer.wait() for writer in tuple(writers)))
        data = await self._use(
            (lambda: self.redis_exact.get(query.exact)) if self.redis_exact is not None else None,
            lambda: self.memory_exact.get(query.exact),
        )
        if data is not None:
            try:
                return CacheLookupResult("HIT-EXACT", CachedCompletion.model_validate_json(data))
            except ValueError:
                logger.warning("Ignoring malformed exact cache entry")

        encoder = (
            self.settings.cache_embedding_model
            if self.settings.cache_embedding_backend == "openai"
            else "hashing-ngram-v1"
        )
        candidate = semantic_scope(request, model, tenant, encoder)
        if self.settings.semantic_cache_enabled and candidate is not None:
            scope, prompt = candidate
            try:
                vector = await self.embedder.embed(prompt)
            except (httpx.HTTPError, ValueError, TypeError, KeyError, IndexError) as exc:
                logger.warning("Semantic embedding skipped: %s", type(exc).__name__)
            else:
                if vector:
                    query.scope, query.vector = scope, vector
                    entries = await self._use(
                        (lambda: self.redis_semantic.matching(scope))
                        if self.redis_semantic is not None
                        else None,
                        lambda: self.memory_semantic.matching(scope),
                    )
                    match = await asyncio.to_thread(
                        best_match, vector, entries, self.settings.semantic_cache_threshold
                    )
                    if match is not None:
                        entry, similarity = match
                        return CacheLookupResult("HIT-SEMANTIC", entry, similarity)
        return CacheLookupResult("MISS", query=query)

    async def store(self, query: CacheQuery, entry: CachedCompletion) -> None:
        if len(entry.content) > MAX_CACHE_BYTES:
            return
        data = entry.model_dump_json().encode()
        if len(data) > MAX_CACHE_BYTES:
            return
        ttl = jittered_ttl(self.settings.exact_cache_ttl_seconds)
        await self._use(
            (lambda: self.redis_exact.put(query.exact, data, ttl))
            if self.redis_exact is not None
            else None,
            lambda: self.memory_exact.put(query.exact, data, ttl),
        )
        if query.scope is not None and query.vector:
            key = query.scope + digest(query.exact)
            value = orjson.dumps({"completion": entry.model_dump(), "vector": query.vector})
            ttl = jittered_ttl(self.settings.semantic_cache_ttl_seconds)
            await self._use(
                (lambda: self.redis_semantic.put(key, value, ttl))
                if self.redis_semantic is not None
                else None,
                lambda: self.memory_semantic.put(key, value, ttl),
            )
