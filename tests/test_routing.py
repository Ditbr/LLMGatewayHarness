from app.config import Settings
from app.providers.registry import ProviderRegistry
from app.resilience.gateway import GatewayResilience
from app.routing.router import SmartRouter
from app.schemas.openai import ChatCompletionRequest
from test_e2e_streaming import ENDPOINT, payload
from test_resilience import gateway as gateway


async def test_auto_routes_by_complexity_and_explicit_models_stay_explicit(gateway):
    async with gateway() as (client, _, calls):
        simple = await client.post(ENDPOINT, json=payload("auto", False))
        complex_body = payload("router:auto", False)
        complex_body["messages"][-1]["content"] = "Explain the algorithm step by step"
        complex_response = await client.post(ENDPOINT, json=complex_body)
        explicit = await client.post(ENDPOINT, json=payload("gpt-user-chosen", False))
        assert [
            response.headers["X-Route-Tier"] for response in (simple, complex_response, explicit)
        ] == [
            "simple",
            "complex",
            "explicit",
        ]
        assert [
            response.headers["X-Routed-Model"] for response in (simple, complex_response, explicit)
        ] == [
            "gpt-4o-mini",
            "claude-sonnet-4-6",
            "gpt-user-chosen",
        ]
        assert calls == [
            ("openai", "gpt-4o-mini"),
            ("anthropic", "claude-sonnet-4-6"),
            ("openai", "gpt-user-chosen"),
        ]


def test_auto_plans_ewma_inflight_and_circuit_state():
    settings = Settings(
        _env_file=None,
        router_small_alternatives=["claude-peer"],
        cb_min_requests=1,
        router_ewma_alpha=0.5,
        router_inflight_weight=1,
    )
    registry = ProviderRegistry(settings)
    router = SmartRouter(settings, registry)
    breakers = GatewayResilience(settings, registry, None).breakers
    request = ChatCompletionRequest.model_validate(payload("auto", False))
    primary, alternative = router.classify_and_plan(request, breakers).targets[:2]
    router.on_start(primary)
    assert router.classify_and_plan(request, breakers).model == "claude-peer"
    router.on_end(primary, 1.0, True)
    router.on_start(primary)
    router.on_end(primary, 0.5, True)
    assert router.state(primary).ewma_ttft == 0.75
    router.on_start(alternative)
    router.on_end(alternative, 0.5, True)
    assert router.classify_and_plan(request, breakers).model == "claude-peer"
    breaker = breakers["anthropic"]
    breaker.record_failure(breaker.allow_request())
    assert router.classify_and_plan(request, breakers).model == settings.router_small_model


async def test_system_prompt_and_nonstream_duration_do_not_bias_routing(gateway):
    from app import main

    async with gateway() as (client, _, calls):
        body = payload("auto", False)
        body["messages"][0]["content"] = "架构优化。step by step。 " * 60
        body["messages"][-1]["content"] = "你好"
        response = await client.post(ENDPOINT, json=body)
        assert response.headers["X-Route-Tier"] == "simple"
        assert calls == [("openai", "gpt-4o-mini")]
        target = main.app.state.registry.target("gpt-4o-mini")
        router = main.app.state.router
        assert router.state(target).ewma_ttft is None
        stream = await client.post(ENDPOINT, json={**body, "stream": True})
        assert stream.status_code == 200 and "data: [DONE]" in stream.text
        assert router.state(target).ewma_ttft is not None
        assert router.state(target).in_flight == 0
        router.on_end(target, None, False)
        assert router.state(target).in_flight == 0
