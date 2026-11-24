from __future__ import annotations

import asyncio
import os
import socket
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, Request
from redis.asyncio import Redis
from redis.exceptions import ConnectionError

from app import main
from app.config import Settings
from app.providers.base import UpstreamError
from app.providers.registry import ProviderRegistry
from app.resilience.circuit_breaker import CircuitBreaker, CircuitOpenError, CircuitState
from app.resilience.gateway import Reservation
from app.resilience.rate_limiter import FailOpenRateLimiter, MemoryRateLimiter, RedisRateLimiter
from app.resilience.retry import RetryPolicy, call_upstream
from app.resilience.token_counter import estimate_bytes
from mock_upstream import server as mock
from test_e2e_streaming import ENDPOINT, events, payload, serve, wait_active


@pytest.fixture
async def redis_clients():
    url = os.getenv("TEST_REDIS_URL")
    if not url:
        pytest.skip("Set TEST_REDIS_URL to test against real Redis")
    async with Redis.from_url(url) as first, Redis.from_url(url) as second:
        assert await first.ping()
        yield first, second


async def check_atomic_limit(first, second):
    key = uuid4().hex
    decisions = await asyncio.gather(
        *((first if i % 2 else second).acquire(key, 20) for i in range(50))
    )
    assert sum(decision.allowed for decision in decisions) == 3
    assert all(decision.retry_after >= 1 for decision in decisions if not decision.allowed)
    # TPM exhausted, but only three RPM were used.
    rejected = await first.acquire(key, 10)
    assert not rejected.allowed and rejected.remaining_rpm == 2
    await first.reconcile(key, reserved_tokens=20, actual_tokens=10)
    accepted = await second.acquire(key, 10)
    assert accepted.allowed and accepted.remaining_rpm == 1
    too_large = await first.acquire(key, 61)
    assert not too_large.allowed and too_large.remaining_rpm == 1
    assert too_large.retry_after == 0
    await first.reconcile(key, reserved_tokens=10, actual_tokens=20)
    assert not (await second.acquire(key, 1)).allowed
    key = uuid4().hex
    decisions = await asyncio.gather(*(first.acquire(key, 0) for _ in range(50)))
    assert sum(decision.allowed for decision in decisions) == 5


async def test_memory_atomic_limit():
    limiter = MemoryRateLimiter(5, 60, clock=lambda: 0.0)
    await check_atomic_limit(limiter, limiter)


async def test_redis_atomic_limit_across_connections(redis_clients):
    first, second = (RedisRateLimiter(client, 5, 60) for client in redis_clients)
    await check_atomic_limit(first, second)


async def test_token_counter_offline(monkeypatch, tmp_path):
    from app.resilience import token_counter
    from app.schemas.openai import ChatCompletionRequest

    monkeypatch.setenv("TIKTOKEN_CACHE_DIR", str(tmp_path))

    def forbidden(*args):
        pytest.fail("offline estimation should not load a remote vocabulary")

    monkeypatch.setattr(token_counter.tiktoken, "get_encoding", forbidden)
    request = ChatCompletionRequest.model_validate(payload("gpt-4o-mini", False))
    counter = token_counter.TokenCounter()
    assert await counter.prompt(request) == await counter.prompt(request) > 0
    assert await counter.content("你好") == 2


async def test_fail_open_pins_reservation_across_redis_recovery():
    class RecoverableLimiter(MemoryRateLimiter):
        available = False

        async def acquire(self, key, tokens):
            if not self.available:
                raise ConnectionError("Redis unavailable")
            return await super().acquire(key, tokens)

    primary = RecoverableLimiter(10, 50, clock=lambda: 0.0)
    fallback = MemoryRateLimiter(10, 50, clock=lambda: 0.0)
    limiter = FailOpenRateLimiter(primary, fallback, cooldown_seconds=0)
    degraded = await limiter.acquire("tenant", 40)
    assert degraded.allowed and degraded.backend is fallback
    primary.available = True
    recovered = await limiter.acquire("tenant", 40)
    assert recovered.allowed and recovered.backend is primary
    await limiter.reconcile_on(degraded.backend, "tenant", 40, 5)
    assert (await fallback.acquire("tenant", 45)).allowed
    assert not (await primary.acquire("tenant", 11)).allowed


def test_circuit_window_cooldown_and_stale_permits():
    now = 0.0
    breaker = CircuitBreaker(10, 2, 0.5, 5, 1, clock=lambda: now)
    breaker.record_failure(breaker.allow_request())
    now = 11
    breaker.record_success(breaker.allow_request())
    assert breaker.state == CircuitState.CLOSED
    stale = breaker.allow_request()
    breaker.record_failure(breaker.allow_request())
    assert breaker.state == CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        breaker.allow_request()
    now += 5
    probe = breaker.allow_request()
    assert breaker.state == CircuitState.HALF_OPEN
    with pytest.raises(CircuitOpenError):
        breaker.allow_request()
    breaker.record_failure(stale)
    assert breaker.state == CircuitState.HALF_OPEN
    breaker.release(probe)
    breaker.record_failure(breaker.allow_request())
    assert breaker.state == CircuitState.OPEN
    now += 5
    breaker.record_success(breaker.allow_request())
    assert breaker.state == CircuitState.CLOSED


async def test_breaker_bounds_concurrent_half_open_probes():
    now = 0.0
    breaker = CircuitBreaker(10, 1, 0.5, 1, 1, clock=lambda: now)
    breaker.record_failure(breaker.allow_request())
    now = 1
    release = asyncio.Event()
    ready = asyncio.Event()
    decisions = []

    async def attempt():
        permit = None
        try:
            permit = breaker.allow_request()
        except CircuitOpenError:
            decisions.append(False)
        else:
            decisions.append(True)
        if len(decisions) == 24:
            ready.set()
        await release.wait()
        if permit is not None:
            breaker.record_success(permit)

    tasks = [asyncio.create_task(attempt()) for _ in range(24)]
    try:
        await asyncio.wait_for(ready.wait(), 1)
        assert decisions.count(True) == 1
    finally:
        release.set()
        await asyncio.gather(*tasks)
    assert breaker.state == CircuitState.CLOSED


@pytest.mark.parametrize("status", [400, 422, 503])
async def test_retry_and_client_error_classification(status, monkeypatch):
    registry = ProviderRegistry(Settings(_env_file=None))
    chain = registry.resolve_chain("gpt-4o-mini")
    breaker = CircuitBreaker(10, 1 if status != 503 else 3, 0.5, 5, 1)
    breakers = {target.provider.name: breaker for target in chain}
    calls = []
    delays = []
    monkeypatch.setattr(
        "app.resilience.retry.random.uniform", lambda low, high: delays.append((low, high)) or 0
    )

    async def upstream(target):
        calls.append(target.provider.name)
        if len(calls) == 1:
            raise UpstreamError(status, "injected")
        return "success"

    deadline = asyncio.get_running_loop().time() + 1
    policy = RetryPolicy(2, 0.05, 0.1)
    if status == 503:
        result, used, permit = await call_upstream(chain, breakers, policy, deadline, upstream)
        used.record_success(permit)
        assert result == "success"
        assert calls == ["openai_compat", "openai_compat"]
        assert delays == [(0, 0.05)]
    else:
        with pytest.raises(UpstreamError, match="injected"):
            await call_upstream(chain, breakers, policy, deadline, upstream)
        assert calls == ["openai_compat"]
        assert delays == []
    assert breaker.state == CircuitState.CLOSED


@pytest.fixture
def gateway(monkeypatch):
    @asynccontextmanager
    async def start(**overrides):
        upstream = FastAPI()
        calls = []

        async def openai(request: Request):
            calls.append(("openai", (await request.json())["model"]))
            return await mock.mock_openai_chat(request)

        async def anthropic(request: Request):
            calls.append(("anthropic", (await request.json())["model"]))
            return await mock.mock_anthropic_messages(request)

        upstream.post(ENDPOINT)(openai)
        upstream.post("/v1/messages")(anthropic)
        upstream.mount("/", mock.app)
        async with serve(upstream) as upstream_url:
            options = dict(
                rate_limit_backend="memory",
                rate_limit_rpm=200,
                rate_limit_tpm=200_000,
                retry_max_attempts=1,
                retry_base_delay=0,
                retry_max_delay=0,
                timeout_ttft=0.25,
                timeout_read=0.15,
                timeout_total=4,
                cb_window_seconds=30,
                cb_min_requests=2,
                cb_cooldown_seconds=30,
                fallback_anthropic_model="claude-backup",
                fallback_openai_model="gpt-backup",
            )
            options.update(overrides)
            settings = Settings(
                _env_file=None,
                openai_base_url=upstream_url,
                anthropic_base_url=upstream_url,
                **options,
            )
            monkeypatch.setattr(main, "get_settings", lambda: settings)
            async with serve(main.app) as url:
                async with httpx.AsyncClient(
                    base_url=url,
                    timeout=5,
                    headers={
                        "X-Mock-TTFT-Ms": "0",
                        "X-Mock-Chunk-Interval-Ms": "0",
                    },
                    trust_env=False,
                ) as client:
                    yield client, upstream_url, calls

    return start


async def test_gateway_rate_limit_and_tenant_isolation(gateway):
    async with gateway(rate_limit_rpm=1) as (client, _, calls):
        body = payload("gpt-4o-mini", False)
        assert (await client.post(ENDPOINT, json=body)).status_code == 200
        rejected = await client.post(ENDPOINT, json=body)
        assert rejected.status_code == 429
        assert int(rejected.headers["Retry-After"]) >= 1
        assert (
            await client.post(ENDPOINT, json=body, headers={"X-API-Key": "tenant"})
        ).status_code == 200
        idem = await client.post(ENDPOINT, json=body, headers={"Authorization": "Bearer tenant"})
        assert idem.status_code == 429
        assert len(calls) == 2


@pytest.mark.parametrize("mode", ["completion", "stream", "failed_handshake", "disconnect"])
async def test_gateway_reconciles_reservations(gateway, mode, monkeypatch):
    settlements = asyncio.Queue()
    original = MemoryRateLimiter.reconcile

    async def record(self, key, reserved_tokens, actual_tokens):
        await original(self, key, reserved_tokens, actual_tokens)
        settlements.put_nowait((reserved_tokens, actual_tokens))

    monkeypatch.setattr(MemoryRateLimiter, "reconcile", record)
    async with gateway(rate_limit_tpm=700, stream_queue_maxsize=1) as (client, url, _):
        body = {**payload("gpt-4o-mini", mode != "completion"), "max_tokens": 600}
        if mode == "failed_handshake":
            response = await client.post(ENDPOINT, json=body, headers={"X-Mock-Status": "503"})
            assert response.status_code == 503
        elif mode == "disconnect":
            async with client.stream(
                "POST",
                ENDPOINT,
                json=body,
                headers={
                    "X-Mock-Chunk-Interval-Ms": "100",
                },
            ) as response:
                frames = events(response)
                await anext(frames)
                assert (await anext(frames))["choices"][0]["delta"]["content"] == "你好，"
            await wait_active(client, url, 0)
        else:
            assert (await client.post(ENDPOINT, json=body)).status_code == 200
        reserved, actual = await asyncio.wait_for(settlements.get(), 1)
        assert reserved > 600
        assert (
            actual
            == {
                "completion": 22,
                "stream": 22,
                "failed_handshake": 0,
                "disconnect": reserved - 600 + estimate_bytes(len("你好，".encode())),
            }[mode]
        )
        assert (await client.post(ENDPOINT, json=payload("gpt-4o-mini", False))).status_code == 200


async def test_gateway_degrades_with_unreachable_redis(gateway):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        async with gateway(
            rate_limit_backend="redis",
            redis_url=f"redis://127.0.0.1:{port}",
            rate_limit_rpm=1,
        ) as (client, _, _):
            body = payload("gpt-4o-mini", False)
            assert (await client.post(ENDPOINT, json=body)).status_code == 200
            assert (await client.post(ENDPOINT, json=body)).status_code == 429


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("primary", ["openai", "anthropic"])
async def test_gateway_cross_provider_fallback(gateway, stream, primary):
    model, backup = (
        ("gpt-4o-mini", "claude-backup") if primary == "openai" else ("claude-test", "gpt-backup")
    )
    other = "anthropic" if primary == "openai" else "openai"
    async with gateway() as (client, _, calls):
        # The streaming cases exercise TTFT; non-streaming cases exercise a status failure.
        headers = (
            {f"X-Mock-{primary}-TTFT-Ms": "700"} if stream else {f"X-Mock-{primary}-Status": "503"}
        )
        response = await client.post(ENDPOINT, json=payload(model, stream), headers=headers)
        assert response.status_code == 200
        assert calls == [(primary, model), (other, backup)]
        if stream:
            frames = [frame async for frame in events(response)]
            assert frames[0]["model"] == backup
            assert frames[-2]["usage"]["total_tokens"] in {22, 24}
            assert frames[-1] == "[DONE]"
        else:
            assert response.json()["model"] == backup


async def test_stream_read_failure_opens_circuit_without_replaying(gateway):
    async with gateway(cb_min_requests=1) as (client, _, calls):
        body = payload("gpt-4o-mini", True)
        response = await client.post(
            ENDPOINT,
            json=body,
            headers={
                "X-Mock-Stall-After": "2",
                "X-Mock-Stall-Seconds": "2",
            },
        )
        frames = [frame async for frame in events(response)]
        assert response.status_code == 200 and frames[-1]["error"]["type"] == "ReadTimeout"
        assert calls == [("openai", "gpt-4o-mini")]
        assert main.app.state.resilience.breakers["openai_compat"].state == CircuitState.OPEN
        response = await client.post(ENDPOINT, json=body)
        assert response.status_code == 200
        assert calls == [("openai", "gpt-4o-mini"), ("anthropic", "claude-backup")]


async def test_client_disconnect_does_not_open_circuit(gateway):
    async with gateway(cb_min_requests=1) as (client, url, calls):
        async with client.stream(
            "POST",
            ENDPOINT,
            json=payload("gpt-4o-mini", True),
            headers={
                "X-Mock-Chunk-Interval-Ms": "100",
            },
        ) as response:
            assert response.status_code == 200
            await anext(events(response))
        await wait_active(client, url, 0)
        assert main.app.state.resilience.breakers["openai_compat"].state == CircuitState.CLOSED
        assert calls == [("openai", "gpt-4o-mini")]


async def test_fallback_availability_for_30_percent_injected_errors(gateway):
    async with gateway() as (client, _, calls):
        body = payload("gpt-4o-mini", False)
        responses = await asyncio.gather(
            *(
                client.post(
                    ENDPOINT, json=body, headers={"X-Mock-OpenAI-Status": "503"} if i < 30 else {}
                )
                for i in range(100)
            )
        )
        assert sum(response.status_code == 200 for response in responses) / 100 > 0.99
        assert ("anthropic", "claude-backup") in calls


async def test_gateway_uses_real_redis_quota(gateway, redis_clients):
    async with gateway(
        rate_limit_backend="redis",
        redis_url=os.environ["TEST_REDIS_URL"],
        rate_limit_rpm=1,
    ) as (client, _, calls):
        body = payload("gpt-4o-mini", False)
        headers = {"X-API-Key": uuid4().hex}
        assert (await client.post(ENDPOINT, json=body, headers=headers)).status_code == 200
        rejected = await client.post(ENDPOINT, json=body, headers=headers)
        assert rejected.status_code == 429
        assert int(rejected.headers["Retry-After"]) >= 1
        assert len(calls) == 1
        assert not main.app.state.resilience.limiter.guard.degraded


async def test_retry_after_outside_budget_skips_sleep_and_uses_fallback():
    registry = ProviderRegistry(Settings(_env_file=None))
    chain = registry.resolve_chain("gpt-4o-mini")
    breakers = {t.provider.name: CircuitBreaker(10, 5, 0.5, 5, 1) for t in chain}
    calls = []

    async def upstream(target):
        calls.append(target.provider.name)
        if target == chain[0]:
            raise UpstreamError(429, "injected", retry_after="10")
        return "backup"

    policy = RetryPolicy(2, 0, 0)
    assert policy.delay(0, UpstreamError(429, "injected", retry_after="10")) == 10
    deadline = asyncio.get_running_loop().time() + 1
    async with asyncio.timeout(1):
        result, breaker, permit = await call_upstream(chain, breakers, policy, deadline, upstream)
    breaker.record_success(permit)
    assert result == "backup"
    assert calls == ["openai_compat", "anthropic"]


async def test_half_open_stream_probe_reopens_on_read_timeout(gateway):
    async with gateway(cb_min_requests=1, cb_cooldown_seconds=0) as (client, _, calls):
        body = payload("gpt-4o-mini", True)
        failed = await client.post(ENDPOINT, json=body, headers={"X-Mock-OpenAI-Status": "503"})
        assert failed.status_code == 200
        assert calls == [("openai", "gpt-4o-mini"), ("anthropic", "claude-backup")]
        breaker = main.app.state.resilience.breakers["openai_compat"]
        assert breaker.state == CircuitState.OPEN
        async with client.stream(
            "POST",
            ENDPOINT,
            json=body,
            headers={
                "X-Mock-Stall-After": "2",
                "X-Mock-Stall-Seconds": "2",
            },
        ) as response:
            frames = events(response)
            assert (await anext(frames))["model"] == "gpt-4o-mini"
            assert breaker.state == CircuitState.HALF_OPEN
            rest = [frame async for frame in frames]
        assert rest[-1]["error"]["type"] == "ReadTimeout"
        assert breaker.state == CircuitState.OPEN
        assert calls[-1] == ("openai", "gpt-4o-mini") and len(calls) == 3
        recovered = await client.post(ENDPOINT, json=body)
        assert recovered.status_code == 200
        assert [frame async for frame in events(recovered)][-1] == "[DONE]"
        assert main.app.state.resilience.provider_states()["openai_compat"] == CircuitState.CLOSED
        assert calls[-1] == ("openai", "gpt-4o-mini") and len(calls) == 4


async def test_all_circuits_open_returns_503_without_upstream_call(gateway):
    async with gateway(cb_min_requests=1) as (client, _, calls):
        body = payload("gpt-4o-mini", False)
        assert (
            await client.post(ENDPOINT, json=body, headers={"X-Mock-Status": "503"})
        ).status_code == 503
        response = await client.post(ENDPOINT, json=body)
        assert response.status_code == 503
        assert response.json()["detail"] == "No upstream route is currently available"
        assert len(calls) == 2


@pytest.mark.parametrize("half_open", [False, True])
async def test_stream_total_timeout_opens_circuit(gateway, half_open):
    async with gateway(
        cb_min_requests=1,
        cb_cooldown_seconds=0,
        timeout_total=0.35,
        timeout_read=0.5,
    ) as (client, _, calls):
        breaker = main.app.state.resilience.breakers["openai_compat"]
        if half_open:
            breaker.record_failure(breaker.allow_request())
            assert breaker.state == CircuitState.OPEN

        async with client.stream(
            "POST",
            ENDPOINT,
            json=payload("gpt-4o-mini", True),
            headers={"X-Mock-Chunk-Interval-Ms": "100"},
        ) as response:
            assert response.status_code == 200
            frames = events(response)
            assert (await anext(frames))["choices"][0]["delta"]["role"] == "assistant"
            assert breaker.state == (CircuitState.HALF_OPEN if half_open else CircuitState.CLOSED)
            rest = [frame async for frame in frames]

        assert rest[-1]["error"]["type"] == "TimeoutError"
        assert breaker.state == CircuitState.OPEN
        assert calls == [("openai", "gpt-4o-mini")]


async def test_fail_open_skips_redis_during_cooldown_and_recovers():
    now = 0.0
    entered = asyncio.Event()
    resume = asyncio.Event()

    class HangingRedis(MemoryRateLimiter):
        calls = 0

        async def acquire(self, key, tokens):
            self.calls += 1
            if self.calls in {1, 2}:
                raise ConnectionError("unavailable")
            if self.calls == 3:
                entered.set()
                await resume.wait()
            return await super().acquire(key, tokens)

    primary = HangingRedis(100, 100, clock=lambda: now)
    fallback = MemoryRateLimiter(100, 100, clock=lambda: now)
    limiter = FailOpenRateLimiter(primary, fallback, cooldown_seconds=5, clock=lambda: now)

    assert (await limiter.acquire("tenant", 1)).backend is fallback
    now = 4.9
    decisions = await asyncio.gather(*(limiter.acquire("tenant", 1) for _ in range(15)))
    assert all(decision.backend is fallback for decision in decisions)
    assert primary.calls == 1

    now = 5
    assert (await limiter.acquire("tenant", 1)).backend is fallback
    now = 9.9
    assert (await limiter.acquire("tenant", 1)).backend is fallback
    assert primary.calls == 2

    now = 10
    probe = asyncio.create_task(limiter.acquire("tenant", 1))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        decisions = await asyncio.wait_for(
            asyncio.gather(*(limiter.acquire("tenant", 1) for _ in range(15))),
            1,
        )
        assert all(decision.backend is fallback for decision in decisions)
        assert primary.calls == 3
    finally:
        resume.set()
        probed = await probe
    assert probed.backend is primary
    assert (await limiter.acquire("tenant", 1)).backend is primary
    assert primary.calls == 4


@pytest.mark.parametrize("stream", [False, True])
async def test_gateway_rejects_impossible_token_budget_without_charging(gateway, stream):
    async with gateway(rate_limit_rpm=1, rate_limit_tpm=80) as (client, _, calls):
        body = payload("gpt-4o-mini", stream)
        response = await client.post(ENDPOINT, json={**body, "max_tokens": 81})
        assert response.status_code == 400
        assert response.json()["detail"] == "Requested token budget exceeds tenant TPM capacity"
        assert "Retry-After" not in response.headers
        assert not calls

        limiter = main.app.state.resilience.limiter
        assert not limiter._buckets
        accepted = await client.post(ENDPOINT, json={**body, "max_tokens": 20})
        assert accepted.status_code == 200
        blocked = await client.post(ENDPOINT, json={**body, "max_tokens": 20})
        assert blocked.status_code == 429 and int(blocked.headers["Retry-After"]) >= 1
        assert len(calls) == 1


def test_reservation_ignores_null_choices():
    reservation = Reservation(prompt_tokens=3, opened=True)
    reservation.observe_frame(b'data: {"choices":null}\n\n')
    assert reservation.total() == 3


def test_releasing_same_probe_twice_does_not_free_another_probe():
    breaker = CircuitBreaker(10, 1, 0.5, 0, 2, clock=lambda: 0.0)
    breaker.record_failure(breaker.allow_request())
    first = breaker.allow_request()
    second = breaker.allow_request()
    breaker.release(first)
    breaker.release(first)
    third = breaker.allow_request()
    with pytest.raises(CircuitOpenError):
        breaker.allow_request()
    breaker.record_success(second)
    assert breaker.state == CircuitState.HALF_OPEN
    breaker.record_success(third)
    assert breaker.state == CircuitState.CLOSED
