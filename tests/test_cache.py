from __future__ import annotations

import asyncio
import json
from uuid import uuid4

import httpx
import pytest
from redis.asyncio import Redis

from app.cache.exact_cache import MemoryExactCache, exact_key
from app.cache.manager import CacheManager
from app.cache.models import CachedCompletion
from app.config import Settings
from app.schemas.openai import ChatCompletionRequest
from test_e2e_streaming import ENDPOINT, events, payload, wait_active
from test_resilience import gateway as gateway
from test_resilience import redis_clients as redis_clients


def body(prompt="什么是 ASGI", *, stream=False, temperature=0, system="简洁说明"):
    return {
        **payload("gpt-4o-mini", stream),
        "temperature": temperature,
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}],
    }


async def test_memory_exact_cache_has_ttl_and_lru():
    now = 0
    cache = MemoryExactCache(2, clock=lambda: now)
    await cache.put("a", b"a", 3)
    await cache.put("b", b"b", 3)
    assert await cache.get("a") == b"a"
    await cache.put("c", b"c", 6)
    assert await cache.get("b") is None
    now = 3
    assert await cache.get("a") is None
    assert await cache.get("c") == b"c"


def test_exact_key_normalizes_nested_content_and_separates_parameters():
    first = body()
    first["messages"][-1]["content"] = [{"text": "ASGI", "type": "text"}]
    second = body(stream=True)
    second["messages"][-1]["content"] = [{"type": "text", "text": "ASGI"}]
    one, two = map(ChatCompletionRequest.model_validate, [first, second])
    key = exact_key(one, "gpt-4o-mini", "tenant")
    assert key == exact_key(two, "gpt-4o-mini", "tenant")
    assert key != exact_key(two, "claude-test", "tenant")
    assert key != exact_key(two, "gpt-4o-mini", "other")
    assert key != exact_key(two.model_copy(update={"top_p": 0.5}), "gpt-4o-mini", "tenant")


async def test_exact_admission_and_tenant_isolation(gateway):
    async with gateway(cache_backend="memory") as (client, _, calls):

        async def fetch(request, headers=None):
            response = await client.post(ENDPOINT, json=request, headers=headers)
            assert response.status_code == 200
            return response.headers["X-Cache"]

        assert await fetch(body()) == "MISS"
        assert await fetch(body()) == "HIT-EXACT"
        assert await fetch(body(), {"X-API-Key": "other"}) == "MISS"
        assert await fetch(body(temperature=0.7)) == "BYPASS"
        assert await fetch(body(), {"X-Cache-Control": "force,bypass"}) == "BYPASS"
        assert await fetch(body(temperature=0.7), {"X-Cache-Control": "force"}) == "MISS"
        assert await fetch(body(temperature=0.7), {"X-Cache-Control": "force"}) == "HIT-EXACT"
        assert len(calls) == 5


async def test_exact_replays_sse_and_refunds_tpm(gateway, monkeypatch):
    from app.resilience.rate_limiter import MemoryRateLimiter

    reconciled = asyncio.Queue()
    reconcile = MemoryRateLimiter.reconcile

    async def record(self, key, reserved, actual):
        await reconcile(self, key, reserved, actual)
        reconciled.put_nowait(actual)

    monkeypatch.setattr(MemoryRateLimiter, "reconcile", record)
    async with gateway(cache_backend="memory", cache_replay_chunk_size=4) as (client, _, calls):
        cold = await client.post(ENDPOINT, json=body())
        assert cold.headers["X-Cache"] == "MISS"
        assert await asyncio.wait_for(reconciled.get(), 1) == 22
        expected = cold.json()["choices"][0]["message"]["content"]

        for include_usage in (True, False):
            request = {**body(stream=True), "stream_options": {"include_usage": include_usage}}
            cached = await client.post(ENDPOINT, json=request)
            assert cached.headers["X-Cache"] == "HIT-EXACT"
            frames = [frame async for frame in events(cached)]
            assert frames[0]["choices"][0]["delta"]["role"] == "assistant"
            assert frames[-1] == "[DONE]"
            chunks = [chunk for chunk in frames[:-1] if chunk["choices"]]
            assert chunks[-1]["choices"][0]["finish_reason"] == "stop"
            assert (
                "".join(chunk["choices"][0]["delta"].get("content", "") for chunk in chunks)
                == expected
            )
            assert sum(not frame["choices"] for frame in frames[:-1]) == int(include_usage)
            if include_usage:
                assert frames[-2]["usage"]["total_tokens"] == 22
            assert await asyncio.wait_for(reconciled.get(), 1) == 0
        assert len(calls) == 1


async def test_semantic_scope_and_single_turn(gateway):
    async with gateway(cache_backend="memory") as (client, _, calls):
        seed = await client.post(ENDPOINT, json=body())
        near = await client.post(ENDPOINT, json=body("请问什么是 ASGI？"))
        assert near.headers["X-Cache"] == "HIT-SEMANTIC"
        assert near.json()["choices"] == seed.json()["choices"]
        different = await client.post(ENDPOINT, json=body("How to bake sourdough bread?"))
        assert different.headers["X-Cache"] == "MISS"
        system = await client.post(ENDPOINT, json=body("请问什么是 ASGI？", system="输出西班牙语"))
        assert system.headers["X-Cache"] == "MISS"
        multi = body("请问什么是 ASGI？")
        multi["messages"].insert(1, {"role": "assistant", "content": "上轮回复"})
        assert (await client.post(ENDPOINT, json=multi)).headers["X-Cache"] == "MISS"
        assert (
            await client.post(ENDPOINT, json={**body("请问什么是 ASGI？"), "max_tokens": 32})
        ).headers["X-Cache"] == "MISS"
        assert len(calls) == 5


@pytest.mark.parametrize("interruption", ["disconnect", "timeout"])
async def test_incomplete_stream_is_not_cached(gateway, interruption):
    async with gateway(cache_backend="memory", cb_min_requests=10) as (client, upstream, calls):
        request = body(stream=True)
        if interruption == "disconnect":
            async with client.stream(
                "POST", ENDPOINT, json=request, headers={"X-Mock-Chunk-Interval-Ms": "60"}
            ) as response:
                assert response.headers["X-Cache"] == "MISS"
                await anext(events(response))
            await wait_active(client, upstream, 0)
        else:
            interrupted = await client.post(
                ENDPOINT,
                json=request,
                headers={
                    "X-Mock-Stall-After": "2",
                    "X-Mock-Stall-Seconds": "2",
                },
            )
            frames = [frame async for frame in events(interrupted)]
            assert frames[-1]["error"]["type"] == "ReadTimeout"

        complete = await client.post(ENDPOINT, json=request)
        assert complete.headers["X-Cache"] == "MISS"
        assert [frame async for frame in events(complete)][-1] == "[DONE]"
        hit = await client.post(ENDPOINT, json=body())
        assert hit.headers["X-Cache"] == "HIT-EXACT"
        assert len(calls) == 2


async def test_fallback_result_does_not_populate_primary_cache(gateway):
    async with gateway(cache_backend="memory") as (client, _, calls):
        fallback = await client.post(ENDPOINT, json=body(), headers={"X-Mock-OpenAI-Status": "503"})
        assert fallback.headers["X-Routed-Model"] == "claude-backup"
        recovered = await client.post(ENDPOINT, json=body())
        assert recovered.headers["X-Cache"] == "MISS"
        assert recovered.headers["X-Routed-Model"] == "gpt-4o-mini"
        assert len(calls) == 3


async def test_cache_fail_open_to_memory(gateway, unused_tcp_port):
    async with gateway(cache_backend="redis", redis_url=f"redis://127.0.0.1:{unused_tcp_port}") as (
        client,
        _,
        calls,
    ):
        first = await client.post(ENDPOINT, json=body())
        second = await client.post(ENDPOINT, json=body())
        assert first.headers["X-Cache"] == "MISS"
        assert second.headers["X-Cache"] == "HIT-EXACT"
        assert len(calls) == 1


async def test_redis_cache_is_shared_between_managers(redis_clients):
    settings = Settings(_env_file=None)
    tenant = uuid4().hex
    request = ChatCompletionRequest.model_validate(body())
    nearby = ChatCompletionRequest.model_validate(body("请问什么是 ASGI？"))
    async with httpx.AsyncClient() as client:
        writer, reader = (CacheManager(settings, client, redis) for redis in redis_clients)
        model = request.model
        lookup = await writer.lookup(request, model, tenant, "")
        assert lookup.status == "MISS"
        await writer.store(
            lookup.query, CachedCompletion(content="ASGI", model=model, finish_reason="stop")
        )
        key = exact_key(request, model, tenant)
        redis: Redis = redis_clients[0]
        assert 0 < await redis.ttl(key) <= 330
        assert (await reader.lookup(request, model, tenant, "")).status == "HIT-EXACT"
        assert (await reader.lookup(nearby, model, tenant, "")).status == "HIT-SEMANTIC"
        assert (await reader.lookup(nearby, model, "other", "")).status == "MISS"


async def test_optional_openai_embedder_verifies_scope_and_fails_open():
    seen = []

    def upstream(request):
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(200, json={"data": [{"embedding": [3.0, 4.0]}]})
        return httpx.Response(503)

    settings = Settings(
        _env_file=None,
        cache_backend="memory",
        cache_embedding_backend="openai",
        cache_embedding_model="local-test-embedding",
    )
    request = ChatCompletionRequest.model_validate(body())
    async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
        cache = CacheManager(settings, client, None)
        first = await cache.lookup(request, request.model, "tenant", "")
        assert first.query.vector == [0.6, 0.8]
        assert json.loads(seen[0].content) == {
            "input": "什么是 ASGI",
            "model": "local-test-embedding",
        }
        assert seen[0].url.path == "/v1/embeddings"
        failed = await cache.lookup(request, request.model, "other", "")
        assert failed.status == "MISS" and failed.query.vector is None


async def test_tool_turn_bypasses_cache_even_when_forced(gateway):
    async with gateway(cache_backend="memory") as (client, _, calls):
        request = body()
        request["messages"].insert(1, {"role": "tool", "content": "tool result"})
        for _ in range(2):
            response = await client.post(
                ENDPOINT, json=request, headers={"X-Cache-Control": "force"}
            )
            assert response.status_code == 200
            assert response.headers["X-Cache"] == "BYPASS"
        assert len(calls) == 2


async def test_disconnect_after_done_preserves_pending_cache_write(gateway, monkeypatch):
    store = CacheManager.store
    writing = asyncio.Event()
    finished = asyncio.Event()

    async def slow_store(self, query, entry):
        writing.set()
        await asyncio.sleep(0.05)
        await store(self, query, entry)
        finished.set()

    monkeypatch.setattr(CacheManager, "store", slow_store)
    async with gateway(cache_backend="memory") as (client, _, calls):
        async with client.stream("POST", ENDPOINT, json=body(stream=True)) as response:
            assert response.headers["X-Cache"] == "MISS"
            async for frame in events(response):
                if frame == "[DONE]":
                    break
            else:
                pytest.fail("stream ended without [DONE]")
        assert not finished.is_set()
        followup = await client.post(ENDPOINT, json=body())
        assert followup.headers["X-Cache"] == "HIT-EXACT"
        assert writing.is_set() and finished.is_set()
        assert len(calls) == 1


async def test_redis_semantic_capacity_and_expiry_are_scoped(redis_clients):
    from app.cache.semantic_cache import RedisSemanticCache

    redis = redis_clients[0]
    cache = RedisSemanticCache(redis, max_entries=2)
    scope_a, scope_b = f"{uuid4().hex}:", f"{uuid4().hex}:"
    await cache.put(scope_b + "saved", b"saved", 20)
    for i in range(7):
        await cache.put(scope_a + str(i), str(i).encode(), 20)
    assert len(await cache.matching(scope_a)) == 2
    assert [value for _, value in await cache.matching(scope_b)] == [b"saved"]

    expiring = f"{uuid4().hex}:"
    await cache.put(expiring + "short", b"short", 1)
    await cache.put(expiring + "long", b"long", 20)
    index = cache._scope_prefix(expiring) + "index"
    assert await redis.zcard(index) == 2
    assert await redis.ttl(index) > 20
    async with asyncio.timeout(3):
        while await redis.exists(cache._scope_prefix(expiring) + "entry:short"):
            await asyncio.sleep(0.05)
    assert await redis.zcard(index) == 2
    assert [value for _, value in await cache.matching(expiring)] == [b"long"]
    assert await redis.zcard(index) == 1


async def test_rate_limit_timeout_also_degrades_cache(gateway, monkeypatch):
    from redis.exceptions import TimeoutError as RedisTimeout

    from app import main
    from app.cache.exact_cache import RedisExactCache
    from app.resilience.rate_limiter import RedisRateLimiter

    redis_calls = []

    async def slow_limiter(self, key, tokens):
        redis_calls.append("limiter")
        await asyncio.sleep(0.05)
        raise RedisTimeout("Redis unavailable")

    async def unexpected_cache_call(self, key):
        pytest.fail("cache attempted Redis after limiter degraded the shared pool")

    async def unexpected_cache_write(self, key, data, ttl):
        pytest.fail("cache attempted to write into a degraded Redis pool")

    monkeypatch.setattr(RedisRateLimiter, "acquire", slow_limiter)
    monkeypatch.setattr(RedisExactCache, "get", unexpected_cache_call)
    monkeypatch.setattr(RedisExactCache, "put", unexpected_cache_write)
    async with gateway(
        rate_limit_backend="redis",
        cache_backend="redis",
        semantic_cache_enabled=False,
    ) as (client, _, calls):
        assert main.app.state.cache.guard is main.app.state.resilience.limiter.guard
        for expect in ("MISS", "HIT-EXACT"):
            reply = await client.post(ENDPOINT, json=body())
            assert reply.headers["X-Cache"] == expect
        assert redis_calls == ["limiter"]
        assert len(calls) == 1


async def test_cache_recovery_allows_one_probe_and_ignores_stale_failures():
    from redis.exceptions import TimeoutError as RedisTimeout

    from app.resilience.redis_guard import RedisFailOpenGuard

    now = 0.0
    old_entered = asyncio.Event()
    finish_old = asyncio.Event()
    probe_entered = asyncio.Event()
    finish_probe = asyncio.Event()

    class RedisExact:
        calls = 0

        async def get(self, key):
            self.calls += 1
            if self.calls == 1:
                old_entered.set()
                await finish_old.wait()
                raise RedisTimeout("old request")
            if self.calls == 2:
                raise RedisTimeout("degrade")
            if self.calls == 3:
                probe_entered.set()
                await finish_probe.wait()
            return cached

    cached = (
        CachedCompletion(content="ASGI", model="gpt-4o-mini", finish_reason="stop")
        .model_dump_json()
        .encode()
    )
    settings = Settings(_env_file=None, semantic_cache_enabled=False)
    request = ChatCompletionRequest.model_validate(body())
    async with httpx.AsyncClient() as client:
        cache = CacheManager(settings, client, None, guard=RedisFailOpenGuard(5, lambda: now))
        redis = cache.redis_exact = RedisExact()

        async def lookup():
            return (await cache.lookup(request, request.model, "tenant", "")).status

        old = asyncio.create_task(lookup())
        try:
            await asyncio.wait_for(old_entered.wait(), 1)
            assert await lookup() == "MISS"
            now = 4.9
            assert await lookup() == "MISS"
            assert redis.calls == 2 and cache.guard.degraded
            now = 5
            probe = asyncio.create_task(lookup())
            try:
                await asyncio.wait_for(probe_entered.wait(), 1)
                assert await lookup() == "MISS"
                assert redis.calls == 3
            finally:
                finish_probe.set()
                assert await probe == "HIT-EXACT"
        finally:
            finish_old.set()
            assert await old == "MISS"
        assert not cache.guard.degraded
        assert await lookup() == "HIT-EXACT" and redis.calls == 4
