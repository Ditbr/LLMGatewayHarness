from __future__ import annotations

import asyncio
import json

import pytest

from test_e2e_streaming import ENDPOINT, payload
from test_resilience import gateway as gateway


async def test_content_length_rejected_without_reading_body(gateway):
    async with gateway(max_request_body_bytes=512) as (client, _, calls):
        host, port = client.base_url.host, client.base_url.port
        reader, writer = await asyncio.open_connection(host, port)
        try:
            writer.write(
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: localhost\r\nContent-Length: 513\r\nExpect: 100-continue\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()
            response_line = await asyncio.wait_for(reader.readline(), 2)
            assert response_line.startswith(b"HTTP/1.1 413 ")
        finally:
            writer.close()
            await writer.wait_closed()
        assert not calls


@pytest.mark.parametrize("exceeds_limit", [False, True])
async def test_chunked_request_is_validated_before_upstream(gateway, exceeds_limit):
    raw = json.dumps(payload("gpt-4o-mini", False)).encode()

    async def chunks():
        yield raw[:20]
        await asyncio.sleep(0.01)
        yield raw[20:]
        if exceeds_limit:
            yield b" "

    async with gateway(max_request_body_bytes=len(raw)) as (client, _, calls):
        response = await client.post(
            ENDPOINT, content=chunks(), headers={"Content-Type": "application/json"}
        )
        assert response.status_code == (413 if exceeds_limit else 200)
        assert len(calls) == (0 if exceeds_limit else 1)


@pytest.mark.parametrize(
    "header, status",
    [
        ({}, 401),
        ({"X-API-Key": "wrong"}, 401),
        ({"Authorization": "Basic test-key"}, 401),
        ({"X-API-Key": "test-key"}, 200),
        ({"Authorization": "Bearer test-key"}, 200),
    ],
)
async def test_explicit_api_key_allowlist_and_public_probes(gateway, header, status):
    async with gateway(gateway_api_keys=["test-key"]) as (client, _, calls):
        assert (await client.get("/healthz")).status_code == 200
        assert (await client.get("/metrics")).status_code == 200
        response = await client.post(ENDPOINT, json=payload("gpt-4o-mini", False), headers=header)
        assert response.status_code == status
        assert len(calls) == int(status == 200)
        if status == 401:
            assert response.headers["WWW-Authenticate"] == "Bearer"
            assert response.headers["X-Trace-Id"]


async def test_default_gateway_allows_requests_without_api_key(gateway):
    async with gateway() as (client, _, calls):
        assert (await client.post(ENDPOINT, json=payload("gpt-4o-mini", False))).status_code == 200
        assert len(calls) == 1
