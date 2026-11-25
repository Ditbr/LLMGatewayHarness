from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Gateway runtime configuration loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Server
    gateway_host: str = "0.0.0.0"
    gateway_port: int = 8000
    max_request_body_bytes: int = Field(default=2 * 1024 * 1024, gt=0)
    gateway_api_keys: list[str] = Field(default_factory=list)

    # Upstreams (defaults target local mock_upstream on port 8001)
    openai_base_url: str = "http://127.0.0.1:8001"
    openai_api_key: str = "mock-openai-key"

    anthropic_base_url: str = "http://127.0.0.1:8001"
    anthropic_api_key: str = "mock-anthropic-key"
    anthropic_version: str = "2023-06-01"

    # HTTPX connection pool limits
    http_max_connections: int = 500
    http_max_keepalive_connections: int = 100
    http_keepalive_expiry: float = 30.0

    # Layered timeouts (seconds)
    timeout_connect: float = 5.0
    timeout_pool: float = 5.0
    timeout_ttft: float = 15.0
    timeout_read: float = 20.0
    timeout_write: float = 10.0
    timeout_total: float = 180.0

    # Streaming backpressure
    stream_queue_maxsize: int = Field(default=32, gt=0)

    rate_limit_enabled: bool = True
    rate_limit_backend: Literal["redis", "memory"] = "redis"
    rate_limit_rpm: int = Field(default=60, gt=0)
    rate_limit_tpm: int = Field(default=100_000, gt=0)
    rate_limit_default_max_tokens: int = Field(default=512, gt=0)
    redis_timeout: float = Field(default=0.25, gt=0)
    redis_degrade_cooldown_seconds: float = Field(default=5.0, ge=0)

    cb_window_seconds: float = Field(default=30.0, gt=0)
    cb_min_requests: int = Field(default=5, gt=0)
    cb_failure_rate_threshold: float = Field(default=0.5, gt=0, le=1)
    cb_cooldown_seconds: float = Field(default=15.0, ge=0)
    cb_half_open_max_probes: int = Field(default=1, gt=0)

    retry_max_attempts: int = Field(default=2, gt=0)
    retry_base_delay: float = Field(default=0.1, ge=0)
    retry_max_delay: float = Field(default=2.0, ge=0)
    enable_fallback: bool = True
    fallback_anthropic_model: str = "claude-sonnet-4-6"
    fallback_openai_model: str = "gpt-4o-mini"

    cache_enabled: bool = True
    cache_backend: Literal["redis", "memory"] = "redis"
    exact_cache_ttl_seconds: int = Field(default=300, gt=0)
    exact_cache_max_entries: int = Field(default=1000, gt=0)
    semantic_cache_enabled: bool = True
    semantic_cache_threshold: float = Field(default=0.90, ge=0, le=1)
    semantic_cache_ttl_seconds: int = Field(default=300, gt=0)
    semantic_cache_max_entries: int = Field(default=500, gt=0)
    cache_replay_chunk_size: int = Field(default=12, gt=0)
    cache_embedding_backend: Literal["hashing", "openai"] = "hashing"
    cache_embedding_model: str = "text-embedding-3-small"

    router_small_model: str = "gpt-4o-mini"
    router_large_model: str = "claude-sonnet-4-6"
    router_small_alternatives: list[str] = Field(default_factory=list)
    router_large_alternatives: list[str] = Field(default_factory=list)
    router_complex_char_threshold: int = Field(default=300, gt=0)
    router_ewma_alpha: float = Field(default=0.3, gt=0, le=1)
    router_inflight_weight: float = Field(default=0.2, ge=0)

    metrics_enabled: bool = True
    log_json_enabled: bool = True
    # Input and output USD per million tokens, keyed by model.
    metrics_model_prices: dict[str, tuple[float, float]] = Field(default_factory=dict)

    # Redis
    redis_url: str = "redis://127.0.0.1:6379/0"


@lru_cache
def get_settings() -> Settings:
    return Settings()
