from __future__ import annotations

from dataclasses import dataclass

from app.config import Settings
from app.providers.anthropic import AnthropicProvider
from app.providers.base import AbstractProvider
from app.providers.openai_compat import OpenAICompatProvider


@dataclass(frozen=True)
class RouteTarget:
    provider: AbstractProvider
    upstream_model: str


class ProviderRegistry:
    """Resolve model names to upstream provider adapters."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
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

    def target(self, model: str) -> RouteTarget:
        return RouteTarget(self.resolve(model), model)

    def resolve_chain(self, model: str) -> list[RouteTarget]:
        primary = self.resolve(model)
        targets = [RouteTarget(primary, model)]
        if self._settings.enable_fallback:
            if primary is self._anthropic:
                targets.append(RouteTarget(self._openai, self._settings.fallback_openai_model))
            else:
                targets.append(
                    RouteTarget(self._anthropic, self._settings.fallback_anthropic_model)
                )
        return targets

    @property
    def providers(self) -> tuple[AbstractProvider, AbstractProvider]:
        return self._openai, self._anthropic
