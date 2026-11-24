from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol

from app.schemas.openai import ChatCompletionRequest


@dataclass(frozen=True)
class RouteDecision:
    tier: Literal["simple", "complex"]
    score: float
    reason: str


class ComplexityClassifier(Protocol):
    def classify(self, request: ChatCompletionRequest) -> RouteDecision: ...


class HeuristicClassifier:
    _REASONING = (
        "架构",
        "证明",
        "优化",
        "algorithm",
        "refactor",
        "step by step",
        "traceback (most recent call last)",
        "```",
    )

    def __init__(self, char_threshold: int):
        self._threshold = char_threshold

    def classify(self, request: ChatCompletionRequest) -> RouteDecision:
        length = 0
        turns = 0
        needs_reasoning = False
        for message in request.messages:
            if message.role != "user":
                continue
            text = message.content if isinstance(message.content, str) else str(message.content)
            length += len(text)
            turns += 1
            if not needs_reasoning:
                lower = text.casefold()
                needs_reasoning = any(keyword in lower for keyword in self._REASONING)
        score = length / self._threshold + max(0, turns - 1) * 0.5 + needs_reasoning
        if score >= 1:
            reason = "reasoning" if needs_reasoning else "length_or_turns"
            return RouteDecision("complex", score, reason)
        return RouteDecision("simple", score, "short_prompt")
