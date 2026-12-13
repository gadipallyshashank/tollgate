"""Gateway configuration, loaded from YAML."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator


class BreakerConfig(BaseModel):
    failure_threshold: int = Field(default=5, ge=1, description="Failures in a row that open the breaker.")
    reset_timeout_s: float = Field(default=10.0, gt=0, description="How long it stays open before a trial call.")


class UpstreamConfig(BaseModel):
    """One MCP server (or group of replicas) behind the gateway."""

    name: str = Field(description="Namespace prefixed to this server's tool names.")
    urls: list[str] = Field(min_length=1, description="Replicas, tried in order; the first is primary.")
    timeout_s: float = Field(default=10.0, gt=0)
    breaker: BreakerConfig = Field(default_factory=BreakerConfig)
    retry_safe: dict[str, bool] = Field(
        default_factory=dict,
        description="Per-tool override of the server's readOnlyHint/idempotentHint: may a call that "
                    "timed out be sent to another replica?",
    )


class AuthConfig(BaseModel):
    """Expected JWT claims. The signing secret comes from the environment, never from this file."""

    issuer: str = "tollgate-dev"
    audience: str = "tollgate"


class RateLimitConfig(BaseModel):
    per_minute: float = Field(gt=0, description="Steady rate the bucket refills at.")
    burst: int = Field(default=1, ge=1, description="Calls allowed back to back when the bucket is full.")


class AgentConfig(BaseModel):
    allow: list[str] = Field(default_factory=list, description="Tool name patterns, e.g. 'orders__*'.")
    rate_limit: RateLimitConfig | None = None  # None: not rate limited


class OtelConfig(BaseModel):
    endpoint: str | None = Field(default=None, description="OTLP/HTTP base URL, e.g. http://127.0.0.1:4318. "
                                                            "Unset: tracing is off.")
    service_name: str = "tollgate"


class GatewayConfig(BaseModel):
    upstreams: list[UpstreamConfig] = Field(min_length=1)
    separator: str = Field(default="__", min_length=1)
    protocol_version: str = "2026-07-28"
    auth: AuthConfig = Field(default_factory=AuthConfig)
    agents: dict[str, AgentConfig] = Field(default_factory=dict)  # unlisted agents may use nothing
    redis_url: str = "redis://127.0.0.1:6379/0"
    postgres_dsn: str = "postgresql://tollgate:tollgate@127.0.0.1:5433/tollgate"
    idempotency_ttl_s: int = Field(default=86400, gt=0, description="How long saved responses are kept.")
    otel: OtelConfig = Field(default_factory=OtelConfig)

    @model_validator(mode="after")
    def _check_names(self) -> "GatewayConfig":
        seen: set[str] = set()
        for up in self.upstreams:
            if self.separator in up.name:
                raise ValueError(f"upstream name {up.name!r} must not contain separator {self.separator!r}")
            if up.name in seen:
                raise ValueError(f"duplicate upstream name {up.name!r}")
            seen.add(up.name)
        return self


def load_config(path: str | Path) -> GatewayConfig:
    with open(path, encoding="utf-8") as f:
        return GatewayConfig.model_validate(yaml.safe_load(f))
