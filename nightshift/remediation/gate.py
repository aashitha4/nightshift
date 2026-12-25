"""ActionGate: the only way to change a system. It sits on the server side of obs-mcp, so an agent (or a stolen
token) can't skip it.

    propose  -> evidence checked, policy decided, proposal journaled
    execute  -> approval checked, policy decided again on fresh facts, intent journaled, written, result journaled
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from dataclasses import asdict
from typing import Any

from ..chaos.backends import BackendError
from ..evidence import canonical
from .actuators import Actuator, NothingToDoError
from .approval import ApprovalError, ApprovalGate, AutoApprover
from .journal import Journal, WriteLimitError, crashpoint
from .policy import DENY, REVIEW, Decision, Facts, Policy

Verify = Callable[[str], dict[str, Any] | None]          # evidence id -> the served, signature-checked fact


class PolicyDeniedError(RuntimeError):
    def __init__(self, decision: Decision):
        super().__init__(f"{decision.effect} by {decision.rule}: {decision.detail}")
        self.decision = decision


def incident_id(tenant: str, alert: dict[str, Any] | None) -> str:
    """One page is one incident."""
    a = alert or {}
    return "inc-" + hashlib.sha256(canonical([tenant, a.get("fired_at"), a.get("service")]).encode()).hexdigest()[:10]


def action_key(proposal: dict[str, Any]) -> str:
    """The idempotency key: the same action on the same service for the same incident is the same write."""
    return "act-" + hashlib.sha256(canonical([proposal[k] for k in ("tenant", "incident", "action", "service")])
                                   .encode()).hexdigest()[:16]


class ActionGate:
    def __init__(self, tenant: str, journal: Journal, actuator: Actuator, policy: Policy | None = None,
                 approvals: ApprovalGate | None = None, *, retries: int = 2,
                 sleep: Callable[[float], None] = time.sleep):
        self.tenant, self.journal, self.actuator = tenant, journal, actuator
        self.policy = policy or Policy.load()
        self.approvals = approvals or ApprovalGate(journal.secret("approval"), self.policy.approval_ttl_s,
                                                   journal.clock)
        self.retries, self.sleep = retries, sleep

    def _facts(self, evidence_services: list[str], unverified: int, action: str, service: str, incident: str,
               key: str) -> Facts:
        last = self.journal.last_write(self.tenant, service, but=key)
        allowed = action in self.policy.actions
        return Facts(evidence_services=evidence_services, unverified=unverified,
                     writes_this_incident=self.journal.writes(self.tenant, incident, but=key),
                     seconds_since_service_write=None if last is None else self.journal.clock() - last,
                     service_exists=self.actuator.exists(service),
                     replicas=self.actuator.replicas(service) if allowed and action == "scale_deployment" else None)

    def propose(self, *, incident: str, action: str, service: str, evidence_ids: list[str], confidence: float,
                reason: str, verify: Verify) -> dict[str, Any]:
        body = {"tenant": self.tenant, "incident": incident, "action": action, "service": service,
                "evidence_ids": sorted(set(evidence_ids))}
        pid = "pr:" + hashlib.sha256(canonical(body).encode()).hexdigest()[:10]
        known = self.journal.proposal(pid, self.tenant)
        if known is not None:                       # the same proposal again, e.g. from a resumed run
            return known
        served = [verify(e) for e in body["evidence_ids"]]
        facts = self._facts([e["service"] for e in served if e], sum(e is None for e in served), action, service,
                            incident, key=action_key(body))
        decision = self.policy.decide(action, service, confidence, facts)
        proposal = {"proposal_id": pid, **body, "confidence": confidence, "reason": reason[:500],
                    "facts": asdict(facts), "decision": decision.as_dict(), "status": "proposed"}
        self.journal.save_proposal(proposal)
        return proposal

    def execute(self, proposal_id: str, approval: str) -> dict[str, Any]:
        with self.journal.exclusive():       # a second caller waits, then finds the first one's result
            return self._execute(proposal_id, approval)

    def _execute(self, proposal_id: str, approval: str) -> dict[str, Any]:
        p = self.journal.proposal(proposal_id, self.tenant)
        if p is None:
            raise ApprovalError("no such proposal for this tenant")
        key, base = action_key(p), {"proposal_id": proposal_id}
        begun = self.journal.action(key)
        approver = self.approvals.check(p, approval, allow_expired=begun is not None)
        if begun is None:
            f = p["facts"]
            decision = self.policy.decide(p["action"], p["service"], p["confidence"],
                                          self._facts(f["evidence_services"], f["unverified"], p["action"],
                                                      p["service"], p["incident"], key))
            auto = approver == AutoApprover.name
            if decision.effect == DENY or (decision.effect == REVIEW and auto):
                raise PolicyDeniedError(decision)
            try:
                params = self.actuator.plan(p["action"], p["service"])
            except NothingToDoError as e:
                return {**base, "status": "nothing_to_do", "note": str(e)}
            limit = self.policy.max_writes_per_incident if auto else None
            try:
                self.journal.begin(key, p, params, approver, limit)
            except WriteLimitError as e:
                raise PolicyDeniedError(Decision(REVIEW, "one-write-per-incident", str(e))) from None
            begun = self.journal.action(key)
            assert begun is not None
            fresh = True
        else:
            fresh = False
        base |= {"action_key": key, "approver": begun["approver"]}
        if begun["status"] != "started":            # settled earlier: report it, touch nothing
            return {**base, "status": begun["status"], "repeat": True, "result": begun["result"]}
        crashpoint("after_begin")
        params = begun["params"]
        if not fresh and self._landed(p, key, params):
            result = {"note": "the write had landed before its result could be recorded; not repeated"}
            self.journal.finish(key, "done", result)
            return {**base, "status": "done", "settled": True, "result": result}
        error = ""
        for attempt in range(self.retries + 1):     # safe: apply() is idempotent for a key
            try:
                result = self.actuator.apply(p["action"], p["service"], key, params)
            except BackendError as e:
                error = str(e)
                if self._landed(p, key, params):
                    result = {"note": f"landed, although the call failed: {error[:200]}"}
                elif attempt < self.retries:
                    self.sleep(2.0 ** (attempt + 1))
                    continue
                else:
                    break
            crashpoint("after_write")
            self.journal.finish(key, "done", result)
            return {**base, "status": "done", "result": result}
        self.journal.finish(key, "failed", {"error": error[:300]})
        return {**base, "status": "failed", "result": {"error": error[:300]}}

    def _landed(self, p: dict[str, Any], key: str, params: dict[str, Any]) -> bool:
        try:
            return self.actuator.applied(p["action"], p["service"], key, params)
        except BackendError:
            return False
