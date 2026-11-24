from __future__ import annotations

from functools import lru_cache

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

    # Redis (Week 2+)
    redis_url: str = "redis://127.0.0.1:6379/0"


@lru_cache
def get_settings() -> Settings:
    return Settings()
