"""Gateway configuration, loaded from YAML."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator


class UpstreamConfig(BaseModel):
    """One MCP server (or group of replicas) behind the gateway."""

    name: str = Field(description="Namespace prefixed to this server's tool names.")
    urls: list[str] = Field(min_length=1, description="Streamable HTTP endpoints; the first is primary.")
    timeout_s: float = Field(default=10.0, gt=0)


class GatewayConfig(BaseModel):
    upstreams: list[UpstreamConfig] = Field(min_length=1)
    separator: str = Field(default="__", min_length=1)
    protocol_version: str = "2026-07-28"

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
