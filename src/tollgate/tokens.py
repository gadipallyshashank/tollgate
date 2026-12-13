"""Make a test token for an agent: python -m tollgate.tokens support-bot

For local development only. In production an identity provider issues tokens.
"""

from __future__ import annotations

import argparse
import time

import jwt

from .auth import load_secret
from .config import load_config


def mint(secret: str, agent: str, issuer: str, audience: str, ttl_s: int = 3600, now: float | None = None) -> str:
    issued = int(time.time() if now is None else now)
    claims = {"sub": agent, "iss": issuer, "aud": audience, "iat": issued, "exp": issued + ttl_s}
    return jwt.encode(claims, secret, algorithm="HS256")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m tollgate.tokens")
    parser.add_argument("agent")
    parser.add_argument("--config", default="config/gateway.yaml")
    parser.add_argument("--ttl", type=int, default=3600, help="lifetime in seconds")
    args = parser.parse_args()

    auth = load_config(args.config).auth
    print(mint(load_secret(), args.agent, auth.issuer, auth.audience, args.ttl))


if __name__ == "__main__":
    main()
