"""From a proposed action to a recovered system (or a hand-over): propose, decide, approve, execute, verify.

The controller holds the execute permission; the agent never does. Running it again for the same incident is
safe at any point: a stored proposal, approval or write is picked up, not repeated.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, Protocol

from ..chaos.backends import BackendError
from .approval import ApprovalError, ApprovalGate, Approver
from .gate import ActionGate, PolicyDeniedError, Verify
from .journal import Journal, crashpoint
from .policy import Decision

Proposal = dict[str, Any]


class Actions(Protocol):
    def propose(self, wanted: Proposal) -> Proposal: ...
    def execute(self, proposal_id: str, approval: str) -> dict[str, Any]: ...


class GateActions:
    """Straight to an ActionGate in this process."""

    def __init__(self, gate: ActionGate, incident: str, verify: Verify):
        self.gate, self.incident, self.verify = gate, incident, verify

    def propose(self, wanted: Proposal) -> Proposal:
        return self.gate.propose(incident=self.incident, verify=self.verify, **wanted)

    def execute(self, proposal_id: str, approval: str) -> dict[str, Any]:
        return self.gate.execute(proposal_id, approval)


class McpActions:
    """Through obs-mcp: the agent's token proposes, a separate execute-scoped token carries out."""

    def __init__(self, proposer: Any, executor: Any):
        self.proposer, self.executor = proposer, executor

    def propose(self, wanted: Proposal) -> Proposal:
        return self.proposer.call("propose_action", **wanted)

    def execute(self, proposal_id: str, approval: str) -> dict[str, Any]:
        return self.executor.call("execute_action", proposal_id=proposal_id, approval=approval)


class RecoveryVerifier:
    """Recovered means N clean SLO checks in a row, not one lucky one. A check that fails is not a clean check."""

    def __init__(self, health: Any, *, clean_checks: int = 3, timeout_s: float = 900.0, poll_s: float = 15.0,
                 sleep: Callable[[float], None] = time.sleep, monotonic: Callable[[], float] = time.monotonic,
                 log: Callable[[str], None] = lambda _: None):
        self.health, self.clean_checks, self.timeout_s, self.poll_s = health, clean_checks, timeout_s, poll_s
        self.sleep, self.monotonic, self.log = sleep, monotonic, log

    def wait(self) -> dict[str, Any]:
        t0, clean, first_clean, problems = self.monotonic(), 0, None, ["never checked"]
        while True:
            try:
                report = self.health.check()
                problems = list(report.problems)
            except BackendError as e:
                problems = [f"health check failed: {e}"[:200]]
            now = self.monotonic() - t0
            if problems:
                clean, first_clean = 0, None
                self.log(f"  … not recovered yet: {'; '.join(problems)[:140]}")
            else:
                clean += 1
                first_clean = now if first_clean is None else first_clean
                if clean >= self.clean_checks:
                    return {"recovered": True, "seconds": round(first_clean, 1), "clean_checks": clean}
            if now >= self.timeout_s:
                return {"recovered": False, "seconds": round(now, 1), "problems": problems[:6]}
            self.sleep(self.poll_s)


class RemediationController:
    def __init__(self, actions: Actions, approver: Approver, approvals: ApprovalGate, journal: Journal,
                 verifier: RecoveryVerifier | None = None, log: Callable[[str], None] = print):
        self.actions, self.approver, self.approvals = actions, approver, approvals
        self.journal, self.verifier, self.log = journal, verifier, log

    def handle(self, wanted: Proposal | None) -> dict[str, Any]:
        """status: handed_over, denied, not_approved, nothing_to_do, failed, executed, recovered, not_recovered."""
        if wanted is None:
            self.log("  ⇢ no action proposed: handing over to a person")
            return {"status": "handed_over", "why": "the agent proposed no action"}
        try:
            p = self.actions.propose(wanted)
        except RuntimeError as e:
            return {"status": "failed", "why": f"proposal: {e}"[:300]}
        d = Decision(**p["decision"])
        out: dict[str, Any] = {"proposal": p, "decision": p["decision"]}
        self.log(f"  ⚖ {p['action']} on {p['service']}: {d.effect} ({d.rule}: {d.detail})")
        approval = self.journal.approval(p["proposal_id"])
        if approval is None:
            if not self.approver.approve(p, d):
                return {**out, "status": "denied" if d.effect == "deny" else "not_approved",
                        "why": f"{d.rule}: {d.detail}"}
            approval = self.approvals.grant(p, self.approver.name)
            self.journal.save_approval(p["proposal_id"], self.approver.name, approval)
        out["approver"] = self.approver.name
        crashpoint("after_approve")
        try:
            done = self.actions.execute(p["proposal_id"], approval)
        except RuntimeError as e:             # refused by the gate, or it could not be reached
            refused = isinstance(e, ApprovalError | PolicyDeniedError) or "refused:" in str(e)
            return {**out, "status": "denied" if refused else "failed", "why": str(e)[:300]}
        out["execution"] = done
        self.log(f"  ⚙ {p['action']} on {p['service']}: {done['status']}"
                 + (f" ({done['note']})" if done.get("note") else ""))
        if done["status"] != "done":
            return {**out, "status": done["status"]}
        if self.verifier is None:
            return {**out, "status": "executed"}
        out["recovery"] = self.verifier.wait()
        return {**out, "status": "recovered" if out["recovery"]["recovered"] else "not_recovered"}
