"""Who is calling? Verifies the agent's JWT and returns its agent id."""

from __future__ import annotations

import os

import jwt

SECRET_ENV = "TOLLGATE_JWT_SECRET"
MIN_SECRET_BYTES = 32  # HS256 keys shorter than the hash output (32 bytes) are weak


class AuthError(Exception):
    """The request has no valid token. The message is for logs, not for the caller."""


class Authenticator:
    def __init__(self, secret: str, issuer: str, audience: str):
        self._secret = secret
        self._issuer = issuer
        self._audience = audience

    def agent_id(self, authorization: str | None) -> str:
        """Return the agent id (the token's `sub`) from an Authorization header."""
        if not authorization:
            raise AuthError("missing Authorization header")
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise AuthError("expected 'Authorization: Bearer <token>'")
        try:
            claims = jwt.decode(
                token,
                self._secret,
                algorithms=["HS256"],  # fixed list: never trust the token's own "alg" header
                issuer=self._issuer,
                audience=self._audience,
                options={"require": ["sub", "iss", "aud", "exp"]},
            )
        except jwt.InvalidTokenError as exc:  # bad signature, expired, wrong audience, ...
            raise AuthError(f"{type(exc).__name__}: {exc}") from exc
        return claims["sub"]


def load_secret() -> str:
    """Read the signing secret from the environment, refusing weak ones."""
    secret = os.environ.get(SECRET_ENV, "")
    if len(secret.encode()) < MIN_SECRET_BYTES:
        raise SystemExit(
            f"Set {SECRET_ENV} to a random string of at least {MIN_SECRET_BYTES} bytes, for example:\n"
            '  python -c "import secrets; print(secrets.token_urlsafe(48))"'
        )
    return secret
