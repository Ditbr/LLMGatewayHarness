from types import SimpleNamespace

import pytest

from app.gateway_flow import StreamCapture
from app.providers.base import StreamStats
from app.resilience.gateway import Reservation, parse_sse_data
from app.schemas.sse import StreamFrame
from test_e2e_streaming import ENDPOINT, events, payload
from test_resilience import gateway as gateway


@pytest.mark.parametrize("model", ["gpt-4o-mini", "claude-test"])
async def test_live_and_cached_sse_reuse_parsed_metadata(gateway, monkeypatch, model):
    def unexpected_decode(*args):
        pytest.fail("provider or cache replay frame decoded twice")

    monkeypatch.setattr("app.gateway_flow.parse_sse_data", unexpected_decode)
    async with gateway(cache_backend="memory") as (client, _, calls):
        body = {**payload(model, True), "temperature": 0}
        for status in ("MISS", "HIT-EXACT"):
            response = await client.post(ENDPOINT, json=body)
            assert response.headers["X-Cache"] == status
            frames = [frame async for frame in events(response)]
            assert frames[-1] == "[DONE]"
            assert frames[-2]["usage"]["completion_tokens"] == 10
        assert len(calls) == 1


@pytest.mark.parametrize("discard", ["size", "unsupported_delta"])
def test_capture_releases_buffer_and_preserves_legacy_bytes(monkeypatch, discard):
    monkeypatch.setattr("app.gateway_flow.MAX_CACHE_BYTES", 5)
    flow = SimpleNamespace(can_store=True, observation=SimpleNamespace(output=lambda: None))
    reservation = Reservation(prompt_tokens=3, opened=True)
    capture = StreamCapture(flow, reservation)
    first = StreamFrame.from_event({"model": "test", "choices": [{"delta": {"content": "12345"}}]})
    assert parse_sse_data(bytes(first))["choices"][0]["delta"]["content"] == "12345"
    assert first.meta.content_text == "12345"
    assert not hasattr(first, "event")
    capture.observe(bytes(first))
    assert capture.parts == ["12345"]
    change = {"content": "6"} if discard == "size" else {"tool_calls": []}
    capture.observe(StreamFrame.from_event({"choices": [{"delta": change}]}))
    assert not capture.cacheable and capture.parts == []
    assert reservation.output_bytes == (6 if discard == "size" else 5)


def test_frame_metadata_discards_text_for_bypass_and_over_budget():
    event = {"model": "test", "choices": [{"delta": {"content": "中" * 32768}}]}
    first = StreamFrame.from_event(event)
    stats = StreamStats()
    stats.limit_content(first, 0)
    assert not hasattr(first, "event")
    assert first.meta.content_text is None
    assert first.meta.content_bytes == 3 * 32768 and first.meta.output_chunks == 1
    assert stats.frame_metadata(event).content_text is None
    stats.limit_content(b"", 3 * 32768)
    assert stats.frame_metadata(event).content_text is not None
    assert stats.frame_metadata(event).content_text is None
