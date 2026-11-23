from __future__ import annotations

from app.providers.anthropic import map_stop_reason, openai_to_anthropic_payload
from app.schemas.openai import ChatCompletionRequest, ChatMessage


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
