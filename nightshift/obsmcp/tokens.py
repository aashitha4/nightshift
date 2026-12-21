"""A small local OAuth 2.1 issuer (client-credentials grant) and the check obs-mcp runs on every bearer token.

Tokens are RS256 JWTs (joserfc, the JOSE library from the Authlib project; Authlib's own `authlib.jose` is
deprecated in its favour). Each token names one tenant, its scopes, its audience (the obs-mcp resource URL) and
an expiry. The tenant comes only from here: no tool takes a tenant argument (spec 6.4).
"""

from __future__ import annotations

import fnmatch
import hashlib
import hmac
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import KeySet, RSAKey
from joserfc.jwt import JWTClaimsRegistry
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

READ, PROPOSE, EXECUTE = "obs:read", "obs:propose", "obs:execute"
SCOPES = (READ, PROPOSE, EXECUTE)
TOKEN_TTL_S = 900
LEEWAY_S = 5


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


@dataclass
class OAuthClient:
    client_id: str
    secret_sha256: str
    tenants: list[str]                 # names or globs ("replay:w01-*"); "*" is for an operator, never an agent
    scopes: list[str]

    def allows(self, tenant: str) -> bool:
        return any(fnmatch.fnmatchcase(tenant, pattern) for pattern in self.tenants)


@dataclass
class Grant:
    """A checked token: who, for which tenant, with which scopes."""
    client_id: str
    tenant: str
    scopes: list[str]
    expires_at: int
    audience: str
    claims: dict[str, Any] = field(default_factory=dict)


class TokenError(Exception):
    def __init__(self, error: str, description: str, status: int = 400):
        super().__init__(description)
        self.error, self.description, self.status = error, description, status


class Issuer:
    def __init__(self, issuer_url: str, clients: list[OAuthClient], key: RSAKey | None = None,
                 ttl_s: int = TOKEN_TTL_S, clock=time.time):
        self.url = issuer_url.rstrip("/")
        self.clients = {c.client_id: c for c in clients}
        self.key = key or RSAKey.generate_key(2048, parameters={"kid": secrets.token_hex(4)})
        self.ttl_s, self.clock = ttl_s, clock

    @classmethod
    def from_file(cls, issuer_url: str, path: Path, **kw: Any) -> Issuer:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return cls(issuer_url, [OAuthClient(**c) for c in raw.get("clients", [])], **kw)

    def public_keys(self) -> KeySet:
        return KeySet([RSAKey.import_key(self.key.as_dict(private=False))])

    def issue(self, client_id: str, client_secret: str, *, tenant: str, scope: str, audience: str) -> dict[str, Any]:
        client = self.clients.get(client_id)
        if client is None or not hmac.compare_digest(client.secret_sha256, hash_secret(client_secret)):
            raise TokenError("invalid_client", "unknown client or wrong secret", 401)
        wanted = scope.split() if scope else [READ]
        if any(s not in SCOPES for s in wanted):
            raise TokenError("invalid_scope", f"scopes are {', '.join(SCOPES)}")
        if any(s not in client.scopes for s in wanted):
            raise TokenError("invalid_scope", "this client may not ask for that scope")
        if not tenant or not client.allows(tenant):
            raise TokenError("invalid_target", "this client may not read that tenant")
        if not audience:
            raise TokenError("invalid_target", "resource (the obs-mcp URL) is required")
        now = int(self.clock())
        claims = {"iss": self.url, "sub": client_id, "client_id": client_id, "aud": audience, "tenant": tenant,
                  "scope": " ".join(sorted(wanted)), "iat": now, "nbf": now, "exp": now + self.ttl_s,
                  "jti": secrets.token_hex(8)}
        token = jwt.encode({"alg": "RS256", "kid": self.key.kid, "typ": "at+jwt"}, claims, self.key)
        return {"access_token": token, "token_type": "Bearer", "expires_in": self.ttl_s, "scope": claims["scope"]}

    # ---------------------------------------------------------------- HTTP endpoints
    async def _token(self, request: Request) -> JSONResponse:
        form = await request.form()
        if form.get("grant_type") != "client_credentials":
            return JSONResponse({"error": "unsupported_grant_type"}, status_code=400)
        try:
            body = self.issue(str(form.get("client_id", "")), str(form.get("client_secret", "")),
                              tenant=str(form.get("tenant", "")), scope=str(form.get("scope", "")),
                              audience=str(form.get("resource", "")))
        except TokenError as e:
            return JSONResponse({"error": e.error, "error_description": e.description}, status_code=e.status)
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    async def _metadata(self, request: Request) -> JSONResponse:
        return JSONResponse({"issuer": self.url, "token_endpoint": f"{self.url}/token",
                             "jwks_uri": f"{self.url}/jwks.json", "grant_types_supported": ["client_credentials"],
                             "token_endpoint_auth_methods_supported": ["client_secret_post"],
                             "scopes_supported": list(SCOPES)})

    async def _jwks(self, request: Request) -> JSONResponse:
        return JSONResponse(self.public_keys().as_dict())

    def routes(self, prefix: str = "") -> list[Route]:
        """Token, JWKS and RFC 8414 metadata routes for an issuer served at <origin><prefix>."""
        return [Route(f"{prefix}/token", self._token, methods=["POST"]),
                Route(f"/.well-known/oauth-authorization-server{prefix}", self._metadata, methods=["GET"]),
                Route(f"{prefix}/jwks.json", self._jwks, methods=["GET"])]


class TokenChecker:
    """Signature, issuer, audience, expiry and tenant: every one must pass, or the request is refused."""

    def __init__(self, keys: KeySet, issuer_url: str, audience: str, tenants: set[str] | None = None,
                 clock=time.time):
        self.keys, self.issuer, self.audience, self.tenants, self.clock = keys, issuer_url.rstrip("/"), audience, \
            tenants, clock

    def check(self, token: str) -> Grant | None:
        try:
            tok = jwt.decode(token, self.keys, algorithms=["RS256"])
            JWTClaimsRegistry(now=int(self.clock()), leeway=LEEWAY_S,
                              iss={"essential": True, "value": self.issuer},
                              aud={"essential": True, "value": self.audience},
                              exp={"essential": True}, tenant={"essential": True},
                              scope={"essential": True}).validate(tok.claims)
        except (JoseError, ValueError):
            return None
        c = tok.claims
        if not isinstance(c["tenant"], str) or (self.tenants is not None and c["tenant"] not in self.tenants):
            return None
        return Grant(client_id=str(c.get("client_id") or c.get("sub")), tenant=c["tenant"],
                     scopes=str(c["scope"]).split(), expires_at=int(c["exp"]), audience=self.audience, claims=c)
