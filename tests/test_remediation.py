"""Policy, approval, the exactly-once executor, kubectl writes, and the check that a system recovered."""

import json
import threading
import time
from types import SimpleNamespace

import pytest

from nightshift.chaos.backends import BackendError
from nightshift.chaos.health import HealthReport, ServiceHealth
from nightshift.remediation.actuators import ANNOTATION, KubectlActuator, SimCluster
from nightshift.remediation.approval import ApprovalError, ApprovalGate, AutoApprover, HumanApprover
from nightshift.remediation.controller import GateActions, RecoveryVerifier, RemediationController
from nightshift.remediation.gate import ActionGate, PolicyDeniedError, action_key, incident_id
from nightshift.remediation.journal import Journal
from nightshift.remediation.policy import ALLOW, DENY, REVIEW, Facts, Policy

RESTART, ROLLBACK, SCALE = "restart_deployment", "rollback_config_change", "scale_deployment"


# ---------------------------------------------------------------- policy
@pytest.mark.parametrize("action,service,confidence,facts,effect,rule", [
    (ROLLBACK, "payment", 0.9, {}, ALLOW, "all-rules-passed"),
    ("delete_namespace", "payment", 0.9, {}, DENY, "action-allow-list"),
    (RESTART, "astronomy-db", 0.99, {"evidence_services": ["astronomy-db"]}, DENY, "protected-service"),
    (RESTART, "kafka", 0.99, {"evidence_services": ["kafka"]}, DENY, "protected-service"),
    (RESTART, "flagd", 0.99, {"evidence_services": ["flagd"]}, DENY, "protected-service"),
    (RESTART, "payment", 0.9, {"service_exists": False}, DENY, "known-service"),
    (RESTART, "payment", 0.9, {"evidence_services": []}, DENY, "signed-evidence"),
    (RESTART, "payment", 0.9, {"unverified": 1}, DENY, "signed-evidence"),
    (RESTART, "payment", 0.9, {"evidence_services": ["cart"]}, DENY, "evidence-about-target"),
    (SCALE, "payment", 0.9, {"replicas": 3}, DENY, "replica-limit"),
    (SCALE, "payment", 0.9, {"replicas": 2}, ALLOW, "all-rules-passed"),
    (RESTART, "payment", 0.9, {"seconds_since_service_write": 60.0}, DENY, "service-cooldown"),
    (RESTART, "payment", 0.9, {"seconds_since_service_write": 901.0}, ALLOW, "all-rules-passed"),
    (RESTART, "payment", 0.9, {"writes_this_incident": 1}, REVIEW, "one-write-per-incident"),
    (RESTART, "payment", 0.3, {}, REVIEW, "confidence-floor"),
    (RESTART, "payment", float("nan"), {}, REVIEW, "confidence-floor"),
    # a review never hides a deny
    (RESTART, "kafka", 0.1, {"writes_this_incident": 5}, DENY, "protected-service"),
])
def test_policy_decides_and_names_the_rule(action, service, confidence, facts, effect, rule):
    d = Policy.load().decide(action, service, confidence, Facts(**{"evidence_services": ["payment"], **facts}))
    assert (d.effect, d.rule) == (effect, rule)


# ---------------------------------------------------------------- approvals
PROPOSAL = {"proposal_id": "pr:1", "tenant": "t", "incident": "inc-1", "action": RESTART, "service": "payment",
            "evidence_ids": ["ev:a"]}


def test_an_approval_is_bound_to_one_proposal_and_expires():
    now = [1000.0]
    gate = ApprovalGate(b"k" * 32, ttl_s=60, clock=lambda: now[0])
    ok = gate.grant(PROPOSAL, "alice")
    assert gate.check(PROPOSAL, ok) == "alice"
    for changed in ({"service": "cart"}, {"action": SCALE}, {"tenant": "prod"}, {"evidence_ids": []}):
        with pytest.raises(ApprovalError, match="different proposal"):
            gate.check({**PROPOSAL, **changed}, ok)
    forged = json.dumps({**json.loads(ok), "approver": "mallory"})
    other = ApprovalGate(b"x" * 32, clock=lambda: now[0]).grant(PROPOSAL, "alice")
    for bad in (forged, other, "", "{}", "[1]", "null", json.dumps({**json.loads(ok), "expires": 9e9})):
        with pytest.raises(ApprovalError):
            gate.check(PROPOSAL, bad)
    now[0] += 61
    with pytest.raises(ApprovalError, match="expired"):
        gate.check(PROPOSAL, ok)
    assert gate.check(PROPOSAL, ok, allow_expired=True) == "alice"


def test_a_person_can_approve_a_review_but_never_a_deny():
    d = Policy.load().decide
    review, deny = d(RESTART, "payment", 0.1, Facts(["payment"])), d(RESTART, "kafka", 0.9, Facts(["kafka"]))
    yes, no = HumanApprover(ask=lambda _: " Yes "), HumanApprover(ask=lambda _: "y")
    assert yes.approve(PROPOSAL, review) and not no.approve(PROPOSAL, review)
    assert not yes.approve(PROPOSAL, deny) and not AutoApprover().approve(PROPOSAL, review)


# ---------------------------------------------------------------- the gate
class Rig:
    def __init__(self, tmp_path, cluster=None, clock=time.time):
        self.path = tmp_path
        self.cluster = cluster or SimCluster(tmp_path / "cluster.sqlite")
        self.clock = clock
        self.restart()

    def restart(self):
        """A new process: everything in memory is gone, the files stay."""
        self.journal = Journal(self.path / "journal.sqlite", clock=self.clock)
        self.gate = ActionGate("t", self.journal, self.cluster, sleep=lambda _: None)

    def propose(self, service="payment", action=RESTART, incident="inc-1", confidence=0.9):
        return self.gate.propose(incident=incident, action=action, service=service, confidence=confidence,
                                 evidence_ids=[f"ev:{service}"], reason="r",
                                 verify=lambda e: {"service": e.removeprefix("ev:")})

    def approve(self, p, who="auto-approver"):
        return self.gate.approvals.grant(p, who)


@pytest.fixture
def r(tmp_path):
    return Rig(tmp_path)


def test_execute_needs_an_approval_and_repeats_never_write_again(r):
    p = r.propose()
    with pytest.raises(ApprovalError):
        r.gate.execute(p["proposal_id"], "")
    assert r.cluster.writes() == []
    ok = r.approve(p)
    assert r.gate.execute(p["proposal_id"], ok)["status"] == "done"
    r.restart()
    again = r.gate.execute(p["proposal_id"], ok)          # the approval key survives a restart too
    assert again["status"] == "done" and again["repeat"] and len(r.cluster.writes()) == 1


def test_one_auto_approved_write_per_incident_and_a_cooldown_per_service(r):
    first, other = r.propose(), r.propose("cart")           # both proposed before either ran
    assert r.gate.execute(first["proposal_id"], r.approve(first))["status"] == "done"
    with pytest.raises(PolicyDeniedError, match="one-write-per-incident"):
        r.gate.execute(other["proposal_id"], r.approve(other))
    assert r.gate.execute(other["proposal_id"], r.approve(other, "alice"))["status"] == "done"   # a person may
    later = r.propose("payment", incident="inc-2")
    assert later["decision"]["rule"] == "service-cooldown"
    with pytest.raises(PolicyDeniedError, match="service-cooldown"):                             # not even a person
        r.gate.execute(later["proposal_id"], r.approve(later, "alice"))
    assert [w["service"] for w in r.cluster.writes()] == ["payment", "cart"]


def crash(monkeypatch, at):
    class Killed(BaseException):
        pass

    def point(name):
        if name == at:
            raise Killed
    monkeypatch.setattr("nightshift.remediation.gate.crashpoint", point)
    return Killed


@pytest.mark.parametrize("at,before_restart", [("after_begin", 0), ("after_write", 1)])
def test_a_crash_around_the_write_is_settled_not_repeated(r, monkeypatch, at, before_restart):
    p = r.propose()
    ok = r.approve(p)
    with monkeypatch.context() as m:
        killed = crash(m, at)
        with pytest.raises(killed):
            r.gate.execute(p["proposal_id"], ok)
    assert len(r.cluster.writes()) == before_restart
    r.restart()
    out = r.gate.execute(p["proposal_id"], ok)
    assert out["status"] == "done" and len(r.cluster.writes()) == 1
    assert bool(out.get("settled")) == (at == "after_write")


def test_the_simulated_cluster_would_show_a_duplicate_if_nothing_prevented_it(tmp_path, monkeypatch):
    """The control for "0 duplicate writes": without the check for a write that landed, there are two."""
    class Blind(SimCluster):
        def applied(self, *a):
            return False
    r = Rig(tmp_path, Blind(tmp_path / "c.sqlite"))
    p = r.propose()
    ok = r.approve(p)
    with monkeypatch.context() as m:
        killed = crash(m, "after_write")
        with pytest.raises(killed):
            r.gate.execute(p["proposal_id"], ok)
    r.restart()
    r.gate.execute(p["proposal_id"], ok)
    assert len(r.cluster.writes()) == 2


def test_two_servers_executing_at_once_make_one_write(tmp_path):
    class Slow(SimCluster):
        def apply(self, *a):
            time.sleep(0.3)
            return super().apply(*a)
    a = Rig(tmp_path, Slow(tmp_path / "c.sqlite"))
    b = Rig(tmp_path, a.cluster)                            # a second server on the same journal file
    p = a.propose()
    ok, out = a.approve(p), []
    threads = [threading.Thread(target=lambda g=g: out.append(g.execute(p["proposal_id"], ok)))
               for g in (a.gate, b.gate, a.gate)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert [o["status"] for o in out] == ["done"] * 3 and len(a.cluster.writes()) == 1


def test_transient_cluster_errors_are_retried_and_a_lost_reply_is_not(tmp_path):
    class Shaky(SimCluster):
        fails, write_first = 2, False

        def apply(self, *a):
            if self.write_first:
                super().apply(*a)
            if self.fails:
                self.fails -= 1
                raise BackendError("i/o timeout")
            return super().apply(*a)
    r = Rig(tmp_path, Shaky(tmp_path / "c.sqlite"))
    p = r.propose()
    assert r.gate.execute(p["proposal_id"], r.approve(p))["status"] == "done" and len(r.cluster.writes()) == 1
    r.cluster.fails, r.cluster.write_first = 1, True         # it landed, but the reply was lost
    q = r.propose("cart", incident="inc-2")
    out = r.gate.execute(q["proposal_id"], r.approve(q))
    assert out["status"] == "done" and "landed" in out["result"]["note"] and len(r.cluster.writes()) == 2
    r.cluster.fails, r.cluster.write_first = 99, False
    z = r.propose("ad", incident="inc-3")
    assert r.gate.execute(z["proposal_id"], r.approve(z))["status"] == "failed"


def test_incident_and_action_keys_are_stable():
    alert = {"fired_at": "2026-12-18T09:00:00+00:00", "service": "checkout", "summary": "x"}
    assert incident_id("t", alert) == incident_id("t", {**alert, "summary": "reworded"})
    assert incident_id("t", alert) != incident_id("u", alert)
    assert action_key(PROPOSAL) == action_key({**PROPOSAL, "evidence_ids": ["ev:other"], "proposal_id": "pr:2"})
    assert action_key(PROPOSAL) != action_key({**PROPOSAL, "incident": "inc-2"})


# ---------------------------------------------------------------- kubectl
class FakeKubectl:
    """Enough of a Deployment API to see what a write does to it."""

    def __init__(self):
        self.deploy = {"payment": {"spec": {"replicas": 1, "template": {"metadata": {}}}}}
        self.calls, self.rollouts = [], 0

    def __call__(self, cmd, **_):
        args = cmd[cmd.index("-n") + 2:]
        self.calls.append(args)
        out = SimpleNamespace(returncode=0, stdout="", stderr="")
        name = args[2] if args[0] in ("get", "patch") else args[-2].split("/")[-1]
        d = self.deploy.get(name)
        if d is None:
            return SimpleNamespace(returncode=1, stdout="", stderr='Error (NotFound): deployments "x" not found')
        if args[0] == "get":
            out.stdout = json.dumps(d)
        elif args[0] == "patch":
            new = json.loads(args[-1])["spec"]["template"]["metadata"]["annotations"]
            meta = d["spec"]["template"]["metadata"]
            self.rollouts += meta.get("annotations") != new
            meta["annotations"] = new
        elif args[0] == "scale":
            d["spec"]["replicas"] = int(args[-1].split("=")[1])
        return out


def kube(journal=None, active=None):
    k, active, rolled = FakeKubectl(), active if active is not None else set(), []

    def rollback(ref):
        rolled.append(ref["fault"])
        active.discard(ref["fault"])
    act = KubectlActuator("t", "otel-demo", journal or Journal(), rollback=rollback,
                          still_active=lambda ref: ref["fault"] in active, run=k)
    return act, k, rolled


def test_a_repeated_restart_patch_causes_one_rollout():
    act, k, _ = kube()
    assert act.exists("payment") and not act.exists("nope") and not act.applied(RESTART, "payment", "act-1", {})
    act.apply(RESTART, "payment", "act-1", {})
    act.apply(RESTART, "payment", "act-1", {})
    assert act.applied(RESTART, "payment", "act-1", {}) and k.rollouts == 1
    assert k.deploy["payment"]["spec"]["template"]["metadata"]["annotations"] == {ANNOTATION: "act-1"}


def test_scaling_sets_the_planned_count_however_often_it_runs():
    act, k, _ = kube()
    params = act.plan(SCALE, "payment")
    for _ in range(3):
        act.apply(SCALE, "payment", "act-1", params)
    assert params == {"replicas": 2} and k.deploy["payment"]["spec"]["replicas"] == 2


def test_rollback_only_undoes_a_change_made_to_the_named_service():
    j, active = Journal(), {"paymentFailure"}
    act, k, rolled = kube(j, active)
    j.record_change("t", "cfg-1", "payment", {"fault": "paymentFailure", "restart": False})
    r = ActionGate("t", j, act, sleep=lambda _: None)

    def run(service, incident):
        k.deploy.setdefault(service, {"spec": {"replicas": 1, "template": {"metadata": {}}}})
        p = r.propose(incident=incident, action=ROLLBACK, service=service, evidence_ids=["e"], confidence=0.9,
                      reason="", verify=lambda _: {"service": service})
        return r.execute(p["proposal_id"], r.approvals.grant(p, "auto-approver"))
    assert run("cart", "inc-1")["status"] == "nothing_to_do" and active and not rolled      # the wrong service
    assert run("payment", "inc-2")["result"] == {"rolled_back": "cfg-1"} and not active
    assert j.latest_change("t", "payment") is None and k.rollouts == 0


def test_a_rollback_that_needs_a_restart_is_not_done_until_both_happened():
    j, active = Journal(), {"emailMemoryLeak"}
    act, k, _ = kube(j, active)
    k.deploy["email"] = {"spec": {"replicas": 1, "template": {"metadata": {}}}}
    j.record_change("t", "cfg-1", "email", {"fault": "emailMemoryLeak", "restart": True})
    params = act.plan(ROLLBACK, "email")
    active.clear()                                           # died between the rollback and the restart
    assert not act.applied(ROLLBACK, "email", "act-1", params)
    act.apply(ROLLBACK, "email", "act-1", params)
    assert act.applied(ROLLBACK, "email", "act-1", params) and k.rollouts == 1


# ---------------------------------------------------------------- recovery and the controller
class Health:
    def __init__(self, answers):
        self.answers = list(answers)

    def check(self):
        a = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if a == "down":
            raise BackendError("prometheus unreachable")
        return HealthReport([ServiceHealth("checkout", 0.0, 1.0, [] if a == "ok" else ["error ratio 0.3"])])


def wait(answers, **kw):
    t = [0.0]

    def sleep(s):
        t[0] += s
    return RecoveryVerifier(Health(answers), sleep=sleep, monotonic=lambda: t[0], **kw).wait()


def test_recovery_needs_clean_checks_in_a_row():
    assert wait(["bad", "ok", "bad", "ok", "ok", "ok"]) == {"recovered": True, "seconds": 45.0, "clean_checks": 3}
    out = wait(["ok", "ok", "down", "bad"], timeout_s=120)
    assert not out["recovered"] and out["problems"] == ["checkout: error ratio 0.3"]
    assert not wait(["down"], timeout_s=60)["recovered"]     # no answer is not good news


def test_the_controller_picks_up_a_stored_approval_and_hands_over_when_nothing_fits(r):
    asked = []

    class Once(AutoApprover):
        def approve(self, p, d):
            asked.append(p["proposal_id"])
            return super().approve(p, d)

    def controller():
        actions = GateActions(r.gate, "inc-1", lambda e: {"service": "payment"})
        return RemediationController(actions, Once(), r.gate.approvals, r.journal, log=lambda _: None)
    wanted = {"action": RESTART, "service": "payment", "evidence_ids": ["ev:payment"], "confidence": 0.9,
              "reason": "r"}
    assert controller().handle(None)["status"] == "handed_over"
    assert controller().handle(wanted)["status"] == "executed"
    r.restart()
    assert controller().handle(wanted)["status"] == "executed"
    assert len(asked) == 1 and len(r.cluster.writes()) == 1
    low = controller().handle({**wanted, "service": "payment", "action": SCALE, "confidence": 0.2})
    assert low["status"] in ("denied", "not_approved") and len(r.cluster.writes()) == 1
