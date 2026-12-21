"""Evidence: small, citable facts with a stable ID, the query that produced them, and an HMAC signature.

Every fact an analyzer returns is an Evidence. Its ID reads like `ev:metrics:checkout:p95:3f9a2c`: kind,
service, signal, and a short hash of the fact's content, so the same call on the same data gives the same ID
(replay is deterministic) and two different facts never share one.

obs-mcp signs each fact for the tenant it was served to (spec 6.4, 11). The judge accepts a cited ID only if it
was served, its signature checks out for that tenant, and re-running its query gives the same value; anything a
model makes up, or copies from one tenant to another, fails the signature.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
from dataclasses import asdict, dataclass, field
from typing import Any

KINDS = ("metrics", "logs", "traces", "changes", "topology", "runbook")
MAX_TEXT = 300  # free text quoted from telemetry is truncated, and only ever sits inside a data field


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def _clip(value: Any) -> Any:
    if isinstance(value, str):
        return value if len(value) <= MAX_TEXT else value[:MAX_TEXT] + "…"
    if isinstance(value, dict):
        return {k: _clip(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clip(v) for v in value]
    if isinstance(value, float):
        return round(value, 6)
    return value


@dataclass
class Evidence:
    kind: str
    service: str
    signal: str
    claim: str                                  # one generated sentence; never contains raw telemetry text
    data: dict[str, Any]                        # the numbers (and any quoted telemetry) behind the claim
    query: dict[str, Any]                       # how to reproduce it: tool, arguments, and the template used
    id: str = field(default="")

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError(f"evidence kind must be one of {KINDS}")
        self.data, self.query = _clip(self.data), _clip(self.query)
        if not self.id:
            digest = hashlib.sha256(canonical([self.kind, self.service, self.signal, self.data, self.query])
                                    .encode()).hexdigest()[:6]
            self.id = f"ev:{self.kind}:{self.service}:{self.signal}:{digest}"

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def is_evidence(obj: Any) -> bool:
    return isinstance(obj, dict) and isinstance(obj.get("id"), str) and obj["id"].startswith("ev:")


class Signer:
    """HMAC-SHA256 over (tenant, the evidence without its signature). The key never leaves the server."""

    def __init__(self, key: bytes | str | None = None):
        if key is None:
            key = os.environ.get("NIGHTSHIFT_EVIDENCE_KEY") or secrets.token_hex(32)
        self._key = key.encode() if isinstance(key, str) else key

    def _mac(self, tenant: str, ev: dict[str, Any]) -> str:
        body = {k: v for k, v in ev.items() if k != "sig"}
        return hmac.new(self._key, f"{tenant}\n{canonical(body)}".encode(), hashlib.sha256).hexdigest()[:32]

    def sign(self, tenant: str, ev: dict[str, Any]) -> dict[str, Any]:
        return {**ev, "sig": self._mac(tenant, ev)}

    def verify(self, tenant: str, ev: dict[str, Any]) -> bool:
        sig = ev.get("sig")
        return isinstance(sig, str) and hmac.compare_digest(sig, self._mac(tenant, ev))

    def sign_tree(self, tenant: str, result: Any) -> Any:
        """Sign every evidence dict anywhere in a tool result."""
        if is_evidence(result):
            return self.sign(tenant, result)
        if isinstance(result, dict):
            return {k: self.sign_tree(tenant, v) for k, v in result.items()}
        if isinstance(result, list):
            return [self.sign_tree(tenant, v) for v in result]
        return result


def collect(result: Any) -> list[dict[str, Any]]:
    """All evidence dicts in a tool result, in order."""
    out: list[dict[str, Any]] = []
    if is_evidence(result):
        out.append(result)
    elif isinstance(result, dict):
        for v in result.values():
            out.extend(collect(v))
    elif isinstance(result, list):
        for v in result:
            out.extend(collect(v))
    return out
