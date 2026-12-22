"""Kubernetes-native faults through Chaos Mesh: catalog expansion, manifests, the kubectl backend, the orchestrator
path and the leak guard."""

from __future__ import annotations

import json
import re
import subprocess
from typing import Any

import pytest

from nightshift.bench.bundle import Redactor
from nightshift.chaos.backends import BackendError, KubectlChaosMesh, chaos_name
from nightshift.chaos.catalog import SERVICE_LABEL
from nightshift.chaos.orchestrator import NotCleanError, OrchestratorError
from tests.conftest import FakeHealth


class FakeChaosMesh:
    """Experiments in memory. Chaos Mesh reports a new one injected after `lag` polls."""

    def __init__(self, lag: int = 1, never_injects: bool = False):
        self.objects: dict[str, dict[str, Any]] = {}
        self.polls: dict[str, int] = {}
        self.lag, self.never_injects = lag, never_injects
        self.applied: list[dict[str, Any]] = []
        self.deleted: list[str] = []

    def apply(self, fault, variant):
        m = fault.chaos_manifest(variant, chaos_name(fault.flag), "nightshift-chaos", "otel-demo")
        self.objects[fault.flag] = m
        self.polls[fault.flag] = 0
        self.applied.append(m)
        return m

    def injected(self, fault):
        if fault.flag not in self.objects or self.never_injects:
            return False
        self.polls[fault.flag] += 1
        return self.polls[fault.flag] > self.lag

    def exists(self, fault):
        return fault.flag in self.objects

    def delete(self, fault):
        self.objects.pop(fault.flag, None)
        self.deleted.append(fault.flag)

    def active(self):
        return {name: m["metadata"]["annotations"]["nightshift/variant"] for name, m in self.objects.items()}

    def describe(self):
        return "fake-chaos-mesh"


class ChaosHealth(FakeHealth):
    """Unhealthy while an experiment is in place, and for one check after it goes."""

    def __init__(self, store, catalog, chaos: FakeChaosMesh):
        super().__init__(store, catalog)
        self.chaos, self._was_active = chaos, False

    def check(self):
        report = super().check()
        if self.chaos.objects or self._was_active:
            self._was_active = bool(self.chaos.objects)
            for name in self.chaos.objects or ["netDelay@cart"]:
                svc = self.catalog.get(name).root_cause_service
                report.services.append(type(report.services[0])(svc, 0.0, 1800.0, ["p95 1800ms > 800ms"]))
        return report


@pytest.fixture
def chaos_rig(rig, catalog):
    rig.chaos = FakeChaosMesh()
    rig.health = ChaosHealth(rig.store, catalog, rig.chaos)

    def make(**settings):
        orch = rig.make(**settings)
        orch.chaos = rig.chaos
        return orch

    rig.make_chaos = make
    return rig


# --------------------------------------------------------------------------- catalog


def test_templates_expand_to_one_fault_per_target(catalog):
    chaos = [f for f in catalog if f.kind == "chaos"]
    assert len(chaos) == 10
    assert all(f.k8s_only and f.usable and f.bench_variants for f in chaos)
    f = catalog.get("netDelay@product-catalog")
    assert f.mechanism == "network_latency" and f.root_cause_service == "product-catalog"
    assert f.affected_services[0] == "product-catalog" and "frontend" in f.affected_services
    assert {f.mechanism for f in chaos} == {"network_latency", "packet_loss", "memory_pressure"}


def test_flag_faults_are_still_validated_against_flagd_only(catalog, demo_config):
    assert catalog.validate_against(demo_config) == []
    assert sum(f.kind == "flag" for f in catalog) == 22


def test_manifest_merges_variant_and_selects_the_service_by_label(catalog):
    m = catalog.get("netDelay@cart").chaos_manifest("1s", "x", "nightshift-chaos", "otel-demo")
    assert m["apiVersion"] == "chaos-mesh.org/v1alpha1" and m["kind"] == "NetworkChaos"
    assert m["metadata"]["namespace"] == "nightshift-chaos"
    assert m["spec"]["delay"] == {"latency": "1s", "jitter": "20ms", "correlation": "25"}
    assert m["spec"]["selector"] == {"namespaces": ["otel-demo"], "labelSelectors": {SERVICE_LABEL: "cart"}}
    # the template itself is never mutated by a variant
    assert catalog.get("netDelay@cart").chaos_spec["delay"]["latency"] == "300ms"
    with pytest.raises(ValueError, match="no variant"):
        catalog.get("netDelay@cart").chaos_manifest("5s", "x", "ns", "otel-demo")
    with pytest.raises(ValueError, match="not a Chaos Mesh fault"):
        catalog.get("adFailure").chaos_manifest("on", "x", "ns", "otel-demo")


def test_object_names_are_valid_kubernetes_names(catalog):
    for f in catalog:
        if f.kind == "chaos":
            name = chaos_name(f.flag)
            assert re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", name) and len(name) <= 63, name


# --------------------------------------------------------------------------- kubectl backend


def test_kubectl_chaos_mesh_applies_reads_status_and_deletes(monkeypatch, catalog):
    calls: list[tuple[list[str], str | None]] = []
    status = {"status": {"conditions": [{"type": "Selected", "status": "True"},
                                        {"type": "AllInjected", "status": "True"}]}}

    def fake_run(cmd, input=None, **kw):
        calls.append((cmd, input))
        out = json.dumps(status) if "get" in cmd else ""
        return subprocess.CompletedProcess(cmd, 0, out, "")

    monkeypatch.setattr(subprocess, "run", fake_run)
    cm = KubectlChaosMesh(target_namespace="otel-demo", context="k3d-x")
    fault = catalog.get("netLoss@payment")
    manifest = cm.apply(fault, "60%")
    cmd, stdin = calls[0]
    assert cmd[:5] == ["kubectl", "--context", "k3d-x", "-n", "nightshift-chaos"] and cmd[5:] == ["apply", "-f", "-"]
    assert json.loads(stdin) == manifest and manifest["spec"]["loss"]["loss"] == "60"
    assert cm.injected(fault)
    assert calls[-1][0][5:8] == ["get", "networkchaos", "nightshift-netloss-payment"]
    cm.delete(fault)
    assert calls[-1][0][5:8] == ["delete", "networkchaos", "nightshift-netloss-payment"]


def test_kubectl_chaos_mesh_not_injected_until_all_injected_and_missing_is_absent(monkeypatch, catalog):
    replies = iter([
        subprocess.CompletedProcess([], 0, json.dumps({"status": {"conditions": [
            {"type": "AllInjected", "status": "False"}]}}), ""),
        subprocess.CompletedProcess([], 1, "", 'Error from server (NotFound): networkchaos "x" not found'),
        subprocess.CompletedProcess([], 1, "", "connection refused"),
    ])
    monkeypatch.setattr(subprocess, "run", lambda cmd, **kw: next(replies))
    cm = KubectlChaosMesh(target_namespace="otel-demo")
    fault = catalog.get("netDelay@cart")
    assert not cm.injected(fault)
    assert not cm.exists(fault)
    with pytest.raises(BackendError, match="connection refused"):
        cm.exists(fault)


def test_kubectl_chaos_mesh_lists_only_its_own_experiments(monkeypatch):
    items = {"items": [
        {"metadata": {"name": "a", "annotations": {"nightshift/fault": "netDelay@cart", "nightshift/variant": "1s"}}},
        {"metadata": {"name": "b", "annotations": {}}},
    ]}
    seen = []

    def fake_run(cmd, **kw):
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert KubectlChaosMesh(target_namespace="otel-demo").active() == {"netDelay@cart": "1s"}
    assert "app.kubernetes.io/managed-by=nightshift" in seen[0]


# --------------------------------------------------------------------------- orchestrator


def test_episode_waits_for_chaos_mesh_then_deletes_the_experiment(chaos_rig, catalog):
    orch = chaos_rig.make_chaos()
    fault = catalog.get("netDelay@cart")
    rec = orch.run_episode(fault, "1s", hold_s=60)
    assert rec.status == "completed", rec.notes
    assert rec.flag == "netDelay@cart" and rec.mechanism == "network_latency"
    assert chaos_rig.chaos.applied[0]["spec"]["delay"]["latency"] == "1s"
    assert chaos_rig.chaos.deleted == ["netDelay@cart"] and not chaos_rig.chaos.objects
    assert rec.config_hash_injected != rec.config_hash_before
    assert chaos_rig.store.writes == 0          # the flag file is never touched


def test_preflight_refuses_while_an_experiment_is_left_over(chaos_rig, catalog):
    orch = chaos_rig.make_chaos()
    chaos_rig.chaos.apply(catalog.get("netLoss@payment"), "30%")
    with pytest.raises(NotCleanError, match="netLoss@payment"):
        orch.preflight()
    assert orch.revert_all() == {"netLoss@payment": "30%"}
    assert not chaos_rig.chaos.objects


def test_chaos_fault_that_never_injects_is_reverted_and_logged(chaos_rig, catalog):
    chaos_rig.chaos.never_injects = True
    orch = chaos_rig.make_chaos()
    with pytest.raises(OrchestratorError, match="did not report it injected"):
        orch.run_episode(catalog.get("memStress@checkout"), "512MB", hold_s=30)
    rec = chaos_rig.labels.read_all()[-1]
    assert rec.status == "inject_failed" and not chaos_rig.chaos.objects


def test_chaos_fault_needs_kubernetes_and_a_backend(chaos_rig, catalog):
    fault = catalog.get("netDelay@cart")
    with pytest.raises(OrchestratorError, match="only works on Kubernetes"):
        chaos_rig.make_chaos(is_kubernetes=False).inject(fault, "1s")
    with pytest.raises(OrchestratorError, match="no Chaos Mesh backend"):
        chaos_rig.make().inject(fault, "1s")


def test_flag_fault_is_refused_while_an_experiment_runs(chaos_rig, catalog):
    orch = chaos_rig.make_chaos()
    chaos_rig.chaos.apply(catalog.get("netDelay@cart"), "300ms")
    with pytest.raises(OrchestratorError, match="other faults active"):
        orch.inject(catalog.get("adFailure"), "on")


# --------------------------------------------------------------------------- leak guard


def test_redactor_drops_chaos_mesh_traces_of_the_injection(catalog):
    r = Redactor(f.flag for f in catalog)
    logs = [{"service": "cart", "message": "chaos-daemon: applied netem qdisc"},
            {"service": "cart", "message": "GetCart took 1800ms"},
            {"service": "cart", "message": "NetworkChaos nightshift-netdelay-cart injected"}]
    assert [x["message"] for x in r.logs(logs)] == ["GetCart took 1800ms"]
    assert r.text("fault netDelay@cart") == "fault <flag>"


def test_cluster_without_chaos_mesh_has_no_active_experiments(monkeypatch):
    monkeypatch.setattr(subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(
        cmd, 1, "", 'error: the server doesn\'t have a resource type "networkchaos"'))
    assert KubectlChaosMesh(target_namespace="otel-demo").active() == {}


def test_memory_stressor_is_shielded_from_the_oom_killer():
    """The OOM killer must take the service, not the stress process, or the fault leaves no trace."""
    from nightshift.chaos.catalog import Catalog

    for name in ("memStress@checkout", "memStress@product-catalog", "memStress@recommendation"):
        fault = Catalog.load().get(name)
        spec = fault.chaos_manifest("512MB", "x", "nightshift-chaos", "otel-demo")["spec"]
        assert spec["stressors"]["memory"]["oomScoreAdj"] == -1000
