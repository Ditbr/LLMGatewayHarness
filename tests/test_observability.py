import hashlib
import json

from prometheus_client.parser import text_string_to_metric_families

from app import main
from test_e2e_streaming import ENDPOINT, payload, wait_active
from test_resilience import gateway as gateway


def metric(text, name, **labels):
    return sum(
        sample.value
        for family in text_string_to_metric_families(text)
        for sample in family.samples
        if sample.name == name
        and all(sample.labels.get(key) == value for key, value in labels.items())
    )


def access_logs(caplog):
    return [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "llm_gateway.access"
    ]


async def test_metrics_and_access_log_cover_sse_cache_and_circuit(gateway, caplog):
    caplog.set_level("INFO", logger="llm_gateway.access")
    async with gateway(
        cache_backend="memory",
        metrics_model_prices={"gpt-4o-mini": (1.0, 2.0)},
        cb_min_requests=1,
    ) as (client, _, _):
        request = {**payload("gpt-4o-mini", True), "temperature": 0}
        headers = {"X-Trace-Id": "p3-metrics", "X-API-Key": "opaque-tenant"}
        for _ in range(2):
            response = await client.post(ENDPOINT, json=request, headers=headers)
            assert response.status_code == 200
        breaker = main.app.state.resilience.breakers["openai_compat"]
        breaker.record_failure(breaker.allow_request())
        scrape = await client.get("/metrics")
        assert scrape.status_code == 200
        assert "text/plain" in scrape.headers["content-type"]
        assert metric(scrape.text, "llm_gateway_requests_total", status="200") == 2
        assert metric(scrape.text, "llm_gateway_ttft_seconds_count", provider="openai_compat") == 1
        assert metric(scrape.text, "llm_gateway_ttft_seconds_count", provider="cache") == 1
        assert metric(scrape.text, "llm_gateway_tpot_seconds_count", provider="openai_compat") == 1
        assert metric(scrape.text, "llm_gateway_tpot_seconds_count", provider="cache") == 1
        assert (
            metric(scrape.text, "llm_gateway_cache_events_total", layer="exact", result="hit") == 1
        )
        assert metric(scrape.text, "llm_gateway_tokens_total", type="saved") == 22
        assert metric(scrape.text, "llm_gateway_estimated_cost_usd_total", kind="saved") > 0
        assert (
            metric(scrape.text, "llm_gateway_circuit_breaker_state", provider="openai_compat") == 2
        )
        assert metric(scrape.text, "llm_gateway_in_flight_requests") == 0
    log = access_logs(caplog)[-1]
    assert log["trace_id"] == "p3-metrics"
    assert log["tenant_hash"] == hashlib.sha256(b"opaque-tenant").hexdigest()
    assert log["route_tier"] == "explicit" and log["cache_status"] == "HIT-EXACT"
    assert log["completion_tokens"] == 10 and log["tpot_ms"] >= 0


async def test_disconnect_status_and_inflight_metric(gateway, caplog):
    caplog.set_level("INFO", logger="llm_gateway.access")
    async with gateway() as (client, upstream, _):
        async with client.stream(
            "POST",
            ENDPOINT,
            json=payload("gpt-4o-mini", True),
            headers={"X-Mock-Chunk-Interval-Ms": "100"},
        ) as response:
            assert response.status_code == 200
            scrape = await client.get("/metrics")
            assert metric(scrape.text, "llm_gateway_in_flight_requests") == 1
        await wait_active(client, upstream, 0)
        scrape = await client.get("/metrics")
        assert metric(scrape.text, "llm_gateway_in_flight_requests") == 0
        assert metric(scrape.text, "llm_gateway_requests_total", status="499") == 1
        assert access_logs(caplog)[-1]["error_type"] == "ClientDisconnect"


async def test_metrics_and_access_logging_can_be_disabled(gateway, caplog):
    caplog.set_level("INFO", logger="llm_gateway.access")
    async with gateway(metrics_enabled=False, log_json_enabled=False) as (client, _, _):
        assert (await client.post(ENDPOINT, json=payload("gpt-4o-mini", False))).status_code == 200
        assert (await client.get("/metrics")).status_code == 404
    assert access_logs(caplog) == []


async def test_done_then_disconnect_counts_as_success(gateway, caplog, monkeypatch):
    import asyncio
    from app.cache.manager import CacheManager
    from test_e2e_streaming import events

    caplog.set_level("INFO", logger="llm_gateway.access")
    store = CacheManager.store

    async def slow_store(self, query, entry):
        await asyncio.sleep(0.05)
        await store(self, query, entry)

    monkeypatch.setattr(CacheManager, "store", slow_store)
    async with gateway(cache_backend="memory") as (client, _, _):
        async with client.stream(
            "POST",
            ENDPOINT,
            json={**payload("gpt-4o-mini", True), "temperature": 0},
            headers={"X-Trace-Id": "done-before-close"},
        ) as response:
            async for frame in events(response):
                if frame == "[DONE]":
                    break
        assert frame == "[DONE]"
        async with asyncio.timeout(2):
            while not (
                logs := [
                    log for log in access_logs(caplog) if log["trace_id"] == "done-before-close"
                ]
            ):
                await asyncio.sleep(0.01)
        assert logs[0]["status_code"] == 200 and logs[0]["error_type"] is None
        scraped = (await client.get("/metrics")).text
        assert metric(scraped, "llm_gateway_requests_total", status="200") == 1
        assert metric(scraped, "llm_gateway_requests_total", status="499") == 0


async def test_requests_rejected_before_cache_do_not_count_as_bypass(gateway):
    async with gateway(cache_backend="memory", rate_limit_rpm=1, rate_limit_tpm=100) as (
        client,
        _,
        _,
    ):
        body = {**payload("gpt-4o-mini", False), "max_tokens": 10}
        assert (await client.post(ENDPOINT, json={})).status_code == 422
        assert (await client.post(ENDPOINT, json={**body, "max_tokens": 101})).status_code == 400
        assert (await client.post(ENDPOINT, json=body)).status_code == 200
        assert (await client.post(ENDPOINT, json=body)).status_code == 429
        scraped = (await client.get("/metrics")).text
        assert metric(scraped, "llm_gateway_requests_total", cache_status="NONE") == 3
        assert metric(scraped, "llm_gateway_cache_events_total", layer="none", result="bypass") == 1
