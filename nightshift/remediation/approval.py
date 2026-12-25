"""The approval gate. An approval is a signed, short-lived grant bound to the exact content of one proposal:
change the proposal, and the approval no longer matches it. The executor accepts nothing else."""

from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import time
from collections.abc import Callable
from typing import Any, Protocol

from ..evidence import canonical
from .policy import ALLOW, DENY, Decision

BOUND = ("proposal_id", "tenant", "incident", "action", "service", "evidence_ids")


def content_hash(proposal: dict[str, Any]) -> str:
    return hashlib.sha256(canonical({k: proposal.get(k) for k in BOUND}).encode()).hexdigest()


class ApprovalError(RuntimeError):
    pass


class ApprovalGate:
    def __init__(self, key: bytes | None = None, ttl_s: float = 600.0, clock: Callable[[], float] = time.time):
        self._key, self.ttl_s, self.clock = key or secrets.token_bytes(32), ttl_s, clock

    def _mac(self, body: dict[str, Any]) -> str:
        return hmac.new(self._key, canonical(body).encode(), hashlib.sha256).hexdigest()

    def grant(self, proposal: dict[str, Any], approver: str) -> str:
        body = {"proposal": content_hash(proposal), "approver": approver,
                "expires": round(self.clock() + self.ttl_s, 3)}
        return json.dumps({**body, "sig": self._mac(body)}, sort_keys=True)

    def check(self, proposal: dict[str, Any], approval: str, *, allow_expired: bool = False) -> str:
        """The approver's name, or ApprovalError. allow_expired is for finishing a write that had already begun."""
        try:
            raw = json.loads(approval)
            body = {k: raw[k] for k in ("proposal", "approver", "expires")}
            good = hmac.compare_digest(str(raw["sig"]), self._mac(body))
        except (ValueError, TypeError, KeyError):
            raise ApprovalError("no valid approval") from None
        if not good:
            raise ApprovalError("the approval's signature is wrong")
        if body["proposal"] != content_hash(proposal):
            raise ApprovalError("the approval is for a different proposal")
        if self.clock() > float(body["expires"]) and not allow_expired:
            raise ApprovalError("the approval has expired")
        return str(body["approver"])


class Approver(Protocol):
    name: str

    def approve(self, proposal: dict[str, Any], decision: Decision) -> bool: ...


class AutoApprover:
    """For unattended runs on throwaway clusters: approves what policy allows, and nothing else."""
    name = "auto-approver"

    def approve(self, proposal: dict[str, Any], decision: Decision) -> bool:
        return decision.effect == ALLOW


class HumanApprover:
    """Asks at the terminal. A person can approve a `review`, never a `deny`."""

    def __init__(self, name: str = "operator", ask: Callable[[str], str] = input):
        self.name, self.ask = name, ask

    def approve(self, proposal: dict[str, Any], decision: Decision) -> bool:
        if decision.effect == DENY:
            return False
        answer = self.ask(f"\nNightShift proposes: {proposal['action']} on {proposal['service']}\n"
                          f"  evidence: {', '.join(proposal['evidence_ids'])}\n"
                          f"  policy:   {decision.effect} ({decision.rule}: {decision.detail})\n"
                          "Approve? Type yes to run it: ")
        return answer.strip().lower() == "yes"
