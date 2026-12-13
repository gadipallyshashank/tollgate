from __future__ import annotations

import time

import jwt
import pytest

from tollgate.auth import SECRET_ENV, Authenticator, load_secret
from tollgate.jsonrpc import UNAUTHENTICATED

from .conftest import SECRET, token

REFUND = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
          "params": {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 5}}}


def bad_tokens() -> dict[str, str]:
    now = time.time()
    claims = {"sub": "tester", "iss": "tollgate-dev", "aud": "tollgate", "exp": int(now) + 60}
    return {
        "wrong secret": token(secret="another-secret-that-is-also-32-bytes-long"),
        "expired": token(now=now - 7200, ttl_s=3600),
        "wrong audience": token(audience="someone-else"),
        "wrong issuer": token(issuer="evil-issuer"),
        "alg none": jwt.encode(claims, "", algorithm="none"),
        "no sub": jwt.encode({k: v for k, v in claims.items() if k != "sub"}, SECRET, algorithm="HS256"),
        "garbage": "not-a-jwt",
    }


@pytest.mark.parametrize("header", [None, "Basic dGVzdDp0ZXN0", "Bearer "], ids=["missing", "basic", "empty"])
async def test_missing_or_malformed_header_is_401(gateway_client, header):
    headers = {"Authorization": header} if header is not None else {}
    resp = await gateway_client.post("/mcp", json=REFUND, headers=headers)
    assert resp.status_code == 401
    assert resp.headers["WWW-Authenticate"] == "Bearer"
    assert resp.json()["error"]["code"] == UNAUTHENTICATED


@pytest.mark.parametrize("case", list(bad_tokens()))
async def test_invalid_token_is_401_and_never_reaches_upstream(gateway_client, mocks, case):
    bad = bad_tokens()[case]
    resp = await gateway_client.post("/mcp", json=REFUND, headers={"Authorization": f"Bearer {bad}"})
    assert resp.status_code == 401
    assert mocks["payments"].state["refunds"] == []


async def test_healthz_needs_no_token(gateway_client):
    assert (await gateway_client.get("/healthz")).status_code == 200


def test_authenticator_returns_sub():
    auth = Authenticator(SECRET, "tollgate-dev", "tollgate")
    assert auth.agent_id(f"Bearer {token('support-bot')}") == "support-bot"


def test_short_secret_is_refused(monkeypatch):
    monkeypatch.setenv(SECRET_ENV, "too-short")
    with pytest.raises(SystemExit):
        load_secret()
