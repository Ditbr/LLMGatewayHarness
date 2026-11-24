from __future__ import annotations

from dataclasses import dataclass

from app.config import Settings
from app.providers.registry import ProviderRegistry, RouteTarget
from app.resilience.circuit_breaker import CircuitBreaker
from app.routing.classifier import HeuristicClassifier
from app.schemas.openai import ChatCompletionRequest


@dataclass
class TargetState:
    in_flight: int = 0
    ewma_ttft: float | None = None


@dataclass(frozen=True)
class RoutePlan:
    tier: str
    targets: list[RouteTarget]

    @property
    def model(self) -> str:
        return self.targets[0].upstream_model


class SmartRouter:
    def __init__(self, settings: Settings, registry: ProviderRegistry):
        self.settings = settings
        self.registry = registry
        self.classifier = HeuristicClassifier(settings.router_complex_char_threshold)
        models = [
            settings.router_small_model,
            *settings.router_small_alternatives,
            settings.router_large_model,
            *settings.router_large_alternatives,
            settings.fallback_openai_model,
            settings.fallback_anthropic_model,
        ]
        self.models = frozenset(models)
        self._states = {model: TargetState() for model in self.models}
        self._other = {provider.name: TargetState() for provider in registry.providers}

    def state(self, target: RouteTarget) -> TargetState:
        return self._states.get(target.upstream_model) or self._other[target.provider.name]

    def on_start(self, target: RouteTarget) -> None:
        self.state(target).in_flight += 1

    def on_end(self, target: RouteTarget, ttft: float | None, success: bool) -> None:
        state = self.state(target)
        state.in_flight = max(0, state.in_flight - 1)
        if success and ttft is not None:
            current = state.ewma_ttft
            alpha = self.settings.router_ewma_alpha
            state.ewma_ttft = ttft if current is None else alpha * ttft + (1 - alpha) * current

    def classify_and_plan(
        self, request: ChatCompletionRequest, breakers: dict[str, CircuitBreaker]
    ) -> RoutePlan:
        if request.model.casefold() not in {"auto", "router:auto"}:
            return RoutePlan("explicit", self.registry.resolve_chain(request.model))

        tier = self.classifier.classify(request).tier
        if tier == "simple":
            primary, alternatives = (
                self.settings.router_small_model,
                self.settings.router_small_alternatives,
            )
        else:
            primary, alternatives = (
                self.settings.router_large_model,
                self.settings.router_large_alternatives,
            )
        pool = [self.registry.target(model) for model in dict.fromkeys([primary, *alternatives])]
        samples = [
            state.ewma_ttft
            for target in pool
            if (state := self.state(target)).ewma_ttft is not None
        ]
        baseline = min(samples, default=1.0)

        def score(target: RouteTarget) -> tuple[float, int]:
            state = self.state(target)
            effective = state.ewma_ttft if state.ewma_ttft is not None else baseline
            return effective * (
                1 + self.settings.router_inflight_weight * state.in_flight
            ), state.in_flight

        ready = sorted(
            (target for target in pool if breakers[target.provider.name].available), key=score
        )
        blocked = [target for target in pool if target not in ready]
        ordered = list(dict.fromkeys([*ready, *self.registry.resolve_chain(primary)[1:], *blocked]))
        return RoutePlan(tier, ordered)
