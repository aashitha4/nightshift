"""The live closed loop with fakes: real orchestrator, real obs-mcp over HTTP, real gate, fake shop and kubectl."""

import json

from nightshift.closedloop import ClosedLoop, LoopSettings, report
from nightshift.eval.resilience import rule_model
from nightshift.remediation.actuators import KubectlActuator
from nightshift.remediation.approval import AutoApprover, HumanApprover
from tests.test_obsmcp import NOW, A
from tests.test_remediation import FakeKubectl
from tests.test_replay import FakeJaeger, FakeK8s, FakeProm


def loop(rig, tmp_path, approver=None, model=None):
    orch = rig.make()
    kubectl = FakeKubectl()

    def actuator(journal, rollback, still_active):
        return KubectlActuator("staging", "otel-demo", journal, rollback=rollback, still_active=still_active,
                               run=kubectl)
    metrics, spans, logs, _ = A
    return ClosedLoop(orch, tenant="staging", prom=FakeProm(metrics), jaeger=FakeJaeger(spans), k8s=FakeK8s(logs, []),
                      model=model or rule_model(), approver=approver or AutoApprover(), actuator=actuator, out=tmp_path,
                      settings=LoopSettings(baseline_s=1, recovery_timeout_s=300), log=rig.logs.append,
                      sleep=rig.clock.sleep, monotonic=rig.clock.monotonic, now=lambda: NOW)


def test_the_agent_fixes_a_live_fault_by_naming_the_right_service(rig, tmp_path, catalog):
    lp = loop(rig, tmp_path)
    rec = lp.run(catalog.get("paymentFailure"), "50%", "loop-01")
    assert rec["status"] == "recovered" and rec["fixed"] and rec["service_right"], rig.logs
    assert rec["remediation"]["decision"]["effect"] == "allow" and rec["remediation"]["recovery"]["clean_checks"] == 3
    assert not lp.orch.active()
    # neither the model nor any tool result ever carried the fault's name
    seen = json.dumps([rec["run"]["llm_calls"], rec["run"]["tool_calls"], rec["alert"]])
    assert "paymentFailure" not in seen
    assert "ConfigChange on config/cfg-" in seen             # it does see that something changed
    assert "**fixed**" in report([rec]) and "Fixed by the agent: 1/1" in report([rec])


def test_naming_the_wrong_service_fixes_nothing_and_the_harness_cleans_up(rig, tmp_path, catalog):
    lp = loop(rig, tmp_path)                         # telemetry points at payment, but the ad service was changed
    rec = lp.run(catalog.get("adFailure"), catalog.get("adFailure").bench_variants[0], "loop-02")
    assert rec["status"] == "nothing_to_do" and not rec["fixed"] and not rec["service_right"]
    assert rec["fault_removed"] is False and not lp.orch.active()        # reverted by the harness, not the agent


def test_nothing_runs_when_a_person_says_no(rig, tmp_path, catalog):
    lp = loop(rig, tmp_path, approver=HumanApprover(ask=lambda _: "no"))
    rec = lp.run(catalog.get("paymentFailure"), "50%", "loop-03")
    assert rec["status"] == "not_approved" and not rec["fixed"] and not lp.orch.active()
