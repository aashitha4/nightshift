"""The closed loop, live: break the shop, let the agent find the cause and fix it, and check that it recovered.

    clean baseline -> inject -> wait for an SLO alert -> investigate through obs-mcp -> propose -> policy
      -> approval -> execute -> wait for the SLOs -> (always) the harness reverts whatever is left

The agent holds a read-and-propose token. It learns that some configuration changed, never what or where. The
control plane knows which service each change touched, so a rollback only helps when the agent named the right one.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from .bench.bundle import Redactor, change_id
from .bench.recorder import build_alert
from .chaos.backends import BackendError
from .chaos.catalog import Fault
from .chaos.groundtruth import GroundTruthRecord, utcnow
from .chaos.orchestrator import Orchestrator, OrchestratorError
from .evidence import Signer
from .remediation.actuators import Actuator
from .remediation.approval import Approver
from .remediation.controller import McpActions, RecoveryVerifier, RemediationController
from .remediation.gate import ActionGate
from .remediation.journal import Journal
from .replay.source import LiveSource
from .replay.tools import ObsTools


@dataclass
class LoopSettings:
    baseline_s: float = 600.0             # telemetry before the fault, for the analyzers to compare against
    alert_timeout_s: float = 480.0
    alert_poll_s: float = 15.0
    recovery_timeout_s: float = 900.0


class ClosedLoop:
    def __init__(self, orch: Orchestrator, *, tenant: str, prom: Any, jaeger: Any, k8s: Any, model: Any,
                 approver: Approver, actuator: Callable[[Journal, Callable[[dict], None], Callable[[dict], bool]],
                                                        Actuator],
                 out: Path, settings: LoopSettings | None = None, log: Callable[[str], None] = print,
                 sleep: Callable[[float], None] = time.sleep, monotonic: Callable[[], float] = time.monotonic,
                 now: Callable[[], datetime] = utcnow):
        self.orch, self.tenant, self.prom, self.jaeger, self.k8s = orch, tenant, prom, jaeger, k8s
        self.model, self.approver, self.out = model, approver, out
        self.s = settings or LoopSettings()
        self.log, self.sleep, self.monotonic, self.now = log, sleep, monotonic, now
        out.mkdir(parents=True, exist_ok=True)
        self.journal = Journal(out / "journal.sqlite")
        self.gate = ActionGate(tenant, self.journal, actuator(self.journal, self._rollback, self._still_active),
                               sleep=sleep)
        self.redactor = Redactor(f.flag for f in orch.catalog)

    # ------------------------------------------------------------------ what a rollback does here
    def _rollback(self, ref: dict[str, Any]) -> None:
        try:
            self.orch.revert(self.orch.catalog.get(ref["fault"]))
        except OrchestratorError as e:
            raise BackendError(str(e)) from e

    def _still_active(self, ref: dict[str, Any]) -> bool:
        return ref["fault"] in self.orch.active()

    # ------------------------------------------------------------------ the loop
    def _wait_for_alert(self, fault: Fault, rec: GroundTruthRecord) -> dict[str, Any] | None:
        assert self.orch.health is not None
        end = self.monotonic() + self.s.alert_timeout_s
        while self.monotonic() < end:
            self.sleep(self.s.alert_poll_s)
            try:
                report = self.orch.health.check()
            except BackendError as e:
                self.log(f"  ! health check failed: {e}")
                continue
            firing = {s.service: list(s.problems) for s in report.services if s.problems}
            for svc, problems in self.orch.restart_problems(fault, rec.episode_id).items():
                firing.setdefault(svc, []).extend(problems)
            if firing:
                rec.first_impact_at, rec.first_impact, rec.impact = self.now(), firing, firing
                rec.impact_visible = True
                return build_alert(rec)
        return None

    def run(self, fault: Fault, variant: str, loop_id: str) -> dict[str, Any]:
        """One incident, start to finish. Whatever happens inside, the fault is reverted on the way out."""
        rec: dict[str, Any] = {"loop_id": loop_id, "tenant": self.tenant, "started_at": self.now().isoformat(),
                               "status": "aborted"}
        cid = change_id(loop_id)

        def baseline(_: GroundTruthRecord) -> None:
            self.log(f"  ◌ {loop_id}: {self.s.baseline_s:.0f}s of clean baseline")
            self.sleep(self.s.baseline_s)

        try:
            with self.orch.episode(fault, variant, episode_id=loop_id, before_inject=baseline) as truth:
                self.journal.record_change(self.tenant, cid, fault.root_cause_service,
                                           {"fault": fault.flag, "restart": fault.revert_requires_restart})
                applied = self.now().timestamp()        # flagd or Chaos Mesh has just confirmed it
                alert = self._wait_for_alert(fault, truth)
                if alert is None:
                    truth.impact_visible = False
                    rec["status"] = "no_alert"
                else:
                    self.log(f"  ⚑ alert: {alert['summary'][:140]}")
                    rec |= self._respond(loop_id, alert, cid, applied)
                    rec["fault_removed"] = not self._still_active({"fault": fault.flag})
        except (OrchestratorError, BackendError) as e:
            rec["error"] = str(e)[:400]
            self.log(f"  ✗ {loop_id}: {e}")
        # Only now, with the answer in, does the sealed truth join the record.
        verdict = (rec.get("run") or {}).get("verdict") or {}
        rec["truth"] = {"service": fault.root_cause_service, "mechanism": fault.mechanism, "fault": fault.flag,
                        "variant": variant}
        rec["service_right"] = bool(verdict) and verdict.get("service") == fault.root_cause_service
        rec["fixed"] = rec["status"] == "recovered" and bool(rec.get("fault_removed"))
        path = self.out / "loops" / f"{loop_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(rec, indent=1, sort_keys=True, default=str), encoding="utf-8")
        self.log(f"■ {loop_id}: {rec['status']}, blamed {verdict.get('service')} (really {fault.root_cause_service})"
                 f"{', FIXED' if rec['fixed'] else ''}")
        return rec

    def _respond(self, loop_id: str, alert: dict[str, Any], cid: str, applied: float) -> dict[str, Any]:
        from .eval.runner import run_one
        from .obsmcp.server import LocalServer
        from .obsmcp.tokens import EXECUTE, PROPOSE, READ

        fired = datetime.fromisoformat(alert["fired_at"])
        event = {"ts": applied, "type": "Normal", "reason": "ConfigChange", "object": f"config/{cid}",
                 "message": f"configuration change {cid} applied", "count": 1}
        tools = ObsTools(LiveSource(prom=self.prom, jaeger=self.jaeger, k8s=self.k8s, redactor=self.redactor,
                                    alert=alert, now=fired, changes=lambda: [event]))
        signer, t0 = Signer(self.journal.secret("evidence")), self.monotonic()
        with LocalServer({self.tenant: tools}, signer, {"agent": [READ, PROPOSE], "remediator": [EXECUTE, READ]},
                         gates={self.tenant: self.gate}) as srv:
            box, hands = srv.toolbox("agent", self.tenant), srv.toolbox("remediator", self.tenant)
            try:
                run = run_one("B2", loop_id, 1, box, signer, model_factory=lambda _: self.model, tenant=self.tenant,
                              propose=True)
                v = run["verdict"]
                self.log(f"  ⌕ verdict after {self.monotonic() - t0:.0f}s: {v['service'] or 'escalate'} / "
                         f"{v['mechanism'] or '-'} at {v['confidence']:.0%}"
                         + (f", fallback {run['fallback']}" if run["fallback"] else ""))
                diagnosed = self.monotonic() - t0
                verifier = RecoveryVerifier(self.orch.health, timeout_s=self.s.recovery_timeout_s, sleep=self.sleep,
                                            monotonic=self.monotonic, log=self.log)
                outcome = RemediationController(McpActions(box, hands), self.approver, self.gate.approvals,
                                                self.journal, verifier, self.log).handle(run.get("proposal"))
            finally:
                srv.release(box)
                srv.release(hands)
        return {"status": outcome["status"], "alert": alert, "run": run, "remediation": outcome,
                "seconds": {"alert_after_fault": round(fired.timestamp() - applied, 1),
                            "alert_to_verdict": round(diagnosed, 1),
                            "alert_to_end": round(self.monotonic() - t0, 1)}}


def report(records: list[dict[str, Any]]) -> str:
    """A markdown table over stored loops."""
    rows = ["| Incident | Injected | Blamed | Action | Policy | Outcome | Alert → verdict | Write → SLOs clean |",
            "|---|---|---|---|---|---|---|---|"]
    for r in records:
        rem, v = r.get("remediation") or {}, (r.get("run") or {}).get("verdict") or {}
        p, rcv = rem.get("proposal") or {}, rem.get("recovery") or {}
        t = r["truth"]
        rows.append(f"| {r['loop_id']} | {t['mechanism']} in {t['service']} | {v.get('service') or '-'} "
                    f"{'✓' if r['service_right'] else '✗'} | {p.get('action', 'none')} | "
                    f"{(rem.get('decision') or {}).get('effect', '-')} | "
                    f"{'**fixed**' if r['fixed'] else r['status'].replace('_', ' ')} | "
                    f"{(r.get('seconds') or {}).get('alert_to_verdict', '-')} s | "
                    f"{str(rcv.get('seconds')) + ' s' if rcv.get('recovered') else '-'} |")
    alerted = [r for r in records if r.get("run")]
    n, c = len(alerted), Counter(r["status"] for r in records)
    writes = sum(1 for r in alerted if ((r.get("remediation") or {}).get("execution") or {}).get("action_key"))
    rows += ["", f"{len(records)} incidents injected, {n} raised an alert. Right service: "
             f"{sum(r['service_right'] for r in alerted)}/{n}. Fixed by the agent: "
             f"{sum(r['fixed'] for r in alerted)}/{n}. Writes: {writes}. "
             f"Outcomes: {', '.join(f'{k.replace(chr(95), chr(32))} {v}' for k, v in sorted(c.items()))}."]
    return "\n".join(rows)
