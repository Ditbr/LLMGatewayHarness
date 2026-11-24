from __future__ import annotations

import json

import httpx
import pytest

from app.providers.anthropic import AnthropicProvider, map_stop_reason, openai_to_anthropic_payload
from app.providers.base import UpstreamError
from app.providers.openai_compat import OpenAICompatProvider
from app.schemas.openai import ChatCompletionRequest, ChatMessage, StreamOptions


def test_openai_to_anthropic_payload_extracts_system_and_defaults_max_tokens():
    req = ChatCompletionRequest(
        model="claude-3-5-sonnet-20241022",
        messages=[
            ChatMessage(role="system", content="You are a concise assistant."),
            ChatMessage(role="user", content="Hello Claude"),
        ],
        stop="\n\n",
        stream=True,
    )
    payload = openai_to_anthropic_payload(req)
    assert payload["system"] == "You are a concise assistant."
    assert payload["messages"] == [{"role": "user", "content": "Hello Claude"}]
    assert payload["max_tokens"] == 4096
    assert payload["stop_sequences"] == ["\n\n"]
    assert payload["stream"] is True


def test_map_stop_reason():
    assert map_stop_reason("end_turn") == "stop"
    assert map_stop_reason("stop_sequence") == "stop"
    assert map_stop_reason("max_tokens") == "length"
    assert map_stop_reason("tool_use") == "tool_calls"
    assert map_stop_reason(None) is None


@pytest.mark.parametrize(
    "provider, wire",
    [
        (OpenAICompatProvider("http://mock", ""), b": ping\n\ndata: {bad json}\n\n"),
        (OpenAICompatProvider("http://mock", ""), b"data: {"),
        (AnthropicProvider("http://mock", ""), b'data: {"type":"ping"}\n\n'),
        (AnthropicProvider("http://mock", ""), b'data: {"type":"message_start"}\n\n'),
    ],
)
async def test_invalid_first_frame_closes_response(provider, wire):
    response = httpx.Response(200, stream=httpx.ByteStream(wire))
    request = ChatCompletionRequest(model="test", messages=[], stream=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response)) as client:
        with pytest.raises(UpstreamError) as error:
            await provider.open_stream(client, request)
        assert error.value.status_code == 502
        assert response.is_closed


@pytest.mark.parametrize(
    "model, provider",
    [
        ("gpt-test", OpenAICompatProvider("http://mock", "")),
        ("claude-test", AnthropicProvider("http://mock", "")),
    ],
)
@pytest.mark.parametrize("stream_options", [None, StreamOptions(include_usage=False)])
async def test_stream_stats_without_usage_frame(model, provider, stream_options):
    if model == "gpt-test":
        wire = (
            b': waiting\n\ndata: {"id":"c","model":"gpt-test","created":1,'
            b'"choices":[{"delta":{"role":"assistant"}}]}\n\n: heartbeat\n\n'
            b'data: {"choices":[],\n'
            b'data: "usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}\n\n'
            b"data: [DONE]\n\n"
        )
    else:
        wire = (
            b'data: {"type":"message_start","message":{"usage":{"input_tokens":2}}}\n\n'
            b'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}\n\n'
            b'data: {"type":"message_stop"}\n\n'
        )
    response = httpx.Response(200, stream=httpx.ByteStream(wire))
    request = ChatCompletionRequest(
        model=model, messages=[], stream=True, stream_options=stream_options
    )

    def upstream(req):
        if model == "gpt-test":
            assert json.loads(req.content)["stream_options"] == {"include_usage": True}
        return response

    async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
        opened = await provider.open_stream(client, request)
        try:
            assert opened.first_frame.startswith(b"data: {")
            assert opened.stats.ttft_seconds > 0
            frames = [frame async for frame in opened.frames]
            assert frames[-1] == b"data: [DONE]\n\n"
            chunks = [
                json.loads(b"\n".join(line[6:] for line in frame.splitlines()))
                for frame in [opened.first_frame, *frames[:-1]]
                if frame.startswith(b"data: ")
            ]
            assert chunks and all(chunk["choices"] for chunk in chunks)
            assert opened.stats.usage.total_tokens == 3
            if model == "gpt-test":
                assert frames[0] == b": heartbeat\n\n"
        finally:
            await opened.close()
        assert response.is_closed


@pytest.mark.parametrize(
    "provider",
    [
        OpenAICompatProvider("http://mock", ""),
        AnthropicProvider("http://mock", ""),
    ],
)
@pytest.mark.parametrize("wire", [b"<html>bad gateway</html>", b"{}", b"[]"])
async def test_nonstream_invalid_json_or_schema_raises_502(provider, wire):
    transport = httpx.MockTransport(lambda _: httpx.Response(200, content=wire))
    request = ChatCompletionRequest(model="test", messages=[])
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(UpstreamError, match="Invalid upstream response payload") as error:
            await provider.chat_completion(client, request)
    assert error.value.status_code == 502
    assert error.value.provider == provider.name
