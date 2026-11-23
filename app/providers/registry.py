from __future__ import annotations

from app.config import Settings
from app.providers.anthropic import AnthropicProvider
from app.providers.base import AbstractProvider
from app.providers.openai_compat import OpenAICompatProvider


class ProviderRegistry:
    """Resolve model names to upstream provider adapters."""

    def __init__(self, settings: Settings) -> None:
        self._openai = OpenAICompatProvider(
            base_url=settings.openai_base_url,
            api_key=settings.openai_api_key,
            ttft_timeout=settings.timeout_ttft,
        )
        self._anthropic = AnthropicProvider(
            base_url=settings.anthropic_base_url,
            api_key=settings.anthropic_api_key,
            anthropic_version=settings.anthropic_version,
            ttft_timeout=settings.timeout_ttft,
        )

    def resolve(self, model: str) -> AbstractProvider:
        normalized = model.lower()
        if normalized.startswith("claude"):
            return self._anthropic
        return self._openai
