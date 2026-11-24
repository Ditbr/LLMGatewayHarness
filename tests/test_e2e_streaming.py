"""Phase 1 acceptance tests against two Uvicorn servers on real loopback sockets."""

import asyncio
import json
import socket
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request

from app import main
from app.config import Settings
from app.providers.base import OpenedStream, StreamStats
from app.schemas.openai import ChatCompletionRequest, ChatCompletionResponse
from mock_upstream import server as mock

MODELS = ["gpt-4o-mini", "claude-test"]
ENDPOINT = "/v1/chat/completions"
TEXT = "你好，这是 Mock Upstream 生成的流式测试响应：hello。"


@asynccontextmanager
async def serve(app):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:

            async def ready():
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("Uvicorn exited before startup")
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(ready(), 5)
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, 5)


@pytest.fixture
async def services(monkeypatch):
    requests = []
    upstream = FastAPI()

    @upstream.post("/v1/messages")
    async def messages(request: Request):
        requests.append(await request.json())
        return await mock.mock_anthropic_messages(request)

    upstream.mount("/", mock.app)
    async with serve(upstream) as url:
        settings = Settings(
            _env_file=None,
            openai_base_url=url,
            anthropic_base_url=url,
            timeout_ttft=0.6,
            timeout_read=0.25,
            timeout_total=3,
            stream_queue_maxsize=1,
            rate_limit_enabled=False,
            retry_max_attempts=1,
            enable_fallback=False,
        )
        monkeypatch.setattr(main, "get_settings", lambda: settings)
        async with serve(main.app) as gateway:
            async with httpx.AsyncClient(
                base_url=gateway,
                trust_env=False,
                timeout=5,
                headers={"X-Mock-TTFT-Ms": "0", "X-Mock-Chunk-Interval-Ms": "0"},
            ) as client:
                yield client, url, requests


def payload(model, stream):
    return {
        "model": model,
        "stream": stream,
        "stream_options": {"include_usage": True},
        "messages": [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "hello"},
        ],
    }


def usage(model):
    prompt = 14 if model.startswith("claude") else 12
    return {"prompt_tokens": prompt, "completion_tokens": 10, "total_tokens": prompt + 10}


async def events(response):
    async for line in response.aiter_lines():
        if line.startswith("data: "):
            data = line[6:]
            yield data if data == "[DONE]" else json.loads(data)


async def stats(client, url):
    return (await client.get(url + "/mock/stats")).json()


async def wait_active(client, url, count):
    async def poll():
        while True:
            values = await stats(client, url)
            if values["active_streams"] == count:
                return values
            await asyncio.sleep(0.01)

    return await asyncio.wait_for(poll(), 0.5)


async def test_health(services):
    client, url, _ = services
    for path in ["/healthz", url + "/healthz"]:
        response = await client.get(path)
        assert response.status_code == 200 and response.headers["x-trace-id"]


@pytest.mark.parametrize("model", MODELS)
async def test_nonstream(services, model):
    client, _, requests = services
    response = await client.post(
        ENDPOINT, json=payload(model, False), headers={"X-Trace-Id": "test-trace"}
    )
    assert response.status_code == 200
    assert response.headers["x-trace-id"] == "test-trace"
    result = ChatCompletionResponse.model_validate(response.json())
    assert result.model == model
    assert result.choices[0].message.content == TEXT
    assert result.choices[0].finish_reason == "stop"
    assert result.usage.model_dump() == usage(model)
    if model.startswith("claude"):
        assert requests[0]["system"] == "Be brief."
        assert requests[0]["messages"] == [{"role": "user", "content": "hello"}]


@pytest.mark.parametrize("model", MODELS)
async def test_stream_slow_reader(services, model):
    client, url, _ = services
    before = await stats(client, url)
    async with client.stream("POST", ENDPOINT, json=payload(model, True)) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["x-accel-buffering"] == "no"
        frames = []
        async for frame in events(response):
            frames.append(frame)
            await asyncio.sleep(0.01)
    assert frames[-1] == "[DONE]"
    assert frames[-2]["choices"] == [] and frames[-2]["usage"] == usage(model)
    chunks = frames[:-2]
    assert len({c["id"] for c in frames[:-1]}) == 1
    assert all(c["object"] == "chat.completion.chunk" and c["model"] == model for c in frames[:-1])
    choices = [c["choices"][0] for c in chunks]
    assert choices[0]["delta"]["role"] == "assistant"
    assert "".join(c["delta"].get("content", "") for c in choices) == TEXT
    assert choices[-1]["finish_reason"] == "stop"
    after = await wait_active(client, url, 0)
    assert after["completed_streams"] == before["completed_streams"] + 1


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize(
    "headers, status",
    [
        ({"X-Mock-Status": "429"}, 429),
        ({"X-Mock-Status": "500"}, 500),
        ({"X-Mock-TTFT-Ms": "1500"}, 504),
    ],
)
async def test_handshake_failure(services, model, headers, status):
    client, url, _ = services
    response = await client.post(ENDPOINT, json=payload(model, True), headers=headers)
    assert response.status_code == status
    assert response.headers["content-type"].startswith("application/json")
    assert response.json()["detail"]
    await wait_active(client, url, 0)


@pytest.mark.parametrize("model", MODELS)
async def test_read_timeout_after_first_frame(services, model):
    client, url, _ = services
    before = await stats(client, url)
    async with client.stream(
        "POST",
        ENDPOINT,
        json=payload(model, True),
        headers={"X-Mock-Stall-After": "2", "X-Mock-Stall-Seconds": "3"},
    ) as response:
        assert response.status_code == 200
        frames = events(response)
        assert (await frames.__anext__())["choices"][0]["delta"]["role"] == "assistant"
        assert (await frames.__anext__())["choices"][0]["delta"]["content"] == "你好，"
        error = await asyncio.wait_for(frames.__anext__(), 0.75)
        assert error["error"]["type"] == "ReadTimeout"
        assert [frame async for frame in frames] == []
    after = await wait_active(client, url, 0)
    assert after["cancelled_streams"] == before["cancelled_streams"] + 1


@pytest.mark.parametrize("model", MODELS)
async def test_disconnect_after_two_frames(services, model):
    client, url, _ = services
    before = await stats(client, url)
    async with client.stream(
        "POST", ENDPOINT, json=payload(model, True), headers={"X-Mock-Chunk-Interval-Ms": "100"}
    ) as response:
        frames = events(response)
        await frames.__anext__()
        await frames.__anext__()
    after = await wait_active(client, url, 0)
    assert after["cancelled_streams"] == before["cancelled_streams"] + 1


async def test_disconnect_during_handshake(services):
    client, url, _ = services
    before = await stats(client, url)
    request = asyncio.create_task(
        client.post(
            ENDPOINT,
            json=payload(MODELS[0], True),
            headers={"X-Mock-TTFT-Ms": "2000"},
        )
    )
    await wait_active(client, url, 1)
    request.cancel()
    with pytest.raises(asyncio.CancelledError):
        await request
    after = await wait_active(client, url, 0)
    assert after["cancelled_streams"] == before["cancelled_streams"] + 1


async def test_queue_bounds_upstream_read_ahead():
    # Pause the consumer itself so OS socket buffers cannot hide extra reads.
    produced = []
    capacity = 2
    blocked = asyncio.Event()

    async def source():
        for i in range(10):
            produced.append(i)
            if i == capacity + 1:
                blocked.set()
            yield str(i).encode()

    opened = OpenedStream(b"first", source(), StreamStats(), httpx.Response(200))
    stream = main._bounded_sse_stream(opened, capacity)
    try:
        assert await stream.__anext__() == b"first"
        assert await stream.__anext__() == b"0"
        await asyncio.wait_for(blocked.wait(), 1)
        # One delivered, two queued, one in flight awaiting queue.put().
        assert produced == [0, 1, 2, 3]
        assert [frame async for frame in stream] == [str(i).encode() for i in range(1, 10)]
    finally:
        await stream.aclose()
        await opened.close()


async def test_first_event_can_take_longer_than_read_timeout(services):
    client, _, _ = services
    response = await client.post(
        ENDPOINT, json=payload(MODELS[0], True), headers={"X-Mock-TTFT-Ms": "350"}
    )
    assert response.status_code == 200
    assert response.content.endswith(b"data: [DONE]\n\n")


async def test_total_timeout_includes_handshake(services, monkeypatch):
    client, url, _ = services
    monkeypatch.setattr(main.app.state.settings, "timeout_total", 0.5)
    async with client.stream(
        "POST",
        ENDPOINT,
        json=payload(MODELS[0], True),
        headers={"X-Mock-TTFT-Ms": "300", "X-Mock-Chunk-Interval-Ms": "120"},
    ) as response:
        assert response.status_code == 200
        frames = [frame async for frame in events(response)]
    assert frames[-1]["error"]["type"] == "TimeoutError"
    # A fresh 0.5 s budget after the handshake would allow at least four tokens.
    tokens = [c for c in frames[:-1] if c["choices"][0]["delta"].get("content")]
    assert 1 <= len(tokens) <= 2
    await wait_active(client, url, 0)


async def test_total_timeout_before_response_start():
    messages = []
    start_attempts = []

    async def receive():
        await asyncio.Event().wait()

    async def send(message):
        if message["type"] == "http.response.start":
            start_attempts.append(message["status"])
            if message["status"] == 200:
                await asyncio.Event().wait()
        messages.append(message)

    async def frames():
        yield b"second"

    upstream = httpx.Response(200, stream=httpx.ByteStream(b""))
    opened = OpenedStream(b"first", frames(), StreamStats(), upstream)

    class Provider:
        async def open_stream(self, *args):
            return opened

    settings = Settings(_env_file=None, timeout_total=0.05)
    async with httpx.AsyncClient() as client:
        response = main.ProxyStreamResponse(
            Provider(),
            client,
            ChatCompletionRequest(model="test", messages=[], stream=True),
            {},
            settings,
        )
        await response({"type": "http"}, receive, send)

    assert start_attempts == [200, 504]
    assert [message["type"] for message in messages] == [
        "http.response.start",
        "http.response.body",
    ]
    assert messages[0]["status"] == 504
    assert json.loads(messages[1]["body"])["detail"] == "Upstream request timed out"
    assert upstream.is_closed
