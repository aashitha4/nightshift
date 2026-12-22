"""Fault catalog: maps each fault (a flagd flag, or a Chaos Mesh experiment) to the ground truth NightShift is
graded against."""

from __future__ import annotations

import copy
from importlib import resources
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

Mechanism = Literal[
    "error_injection",
    "dependency_unreachable",
    "cpu_saturation",
    "gc_pressure",
    "memory_leak",
    "queue_backlog",
    "datastore_oom",
    "db_lock_contention",
    "latency_injection",
    "traffic_surge",
    "readiness_failure",
    "telemetry_cardinality",
    "agent_runaway_loop",
    "llm_provider_latency",
    "client_side_slowdown",
    "network_latency",
    "packet_loss",
    "memory_pressure",
    "not_a_fault",
]

OFF_VARIANT = "off"


CHAOS_API = "chaos-mesh.org/v1alpha1"
SERVICE_LABEL = "opentelemetry.io/name"     # the demo chart's per-service pod label


def deep_merge(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in extra.items():
        out[k] = deep_merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else copy.deepcopy(v)
    return out


class Fault(BaseModel):
    flag: str                                   # the fault's name: a flagd flag, or <template>@<service>
    kind: Literal["flag", "chaos"] = "flag"
    chaos_kind: str | None = None               # NetworkChaos, StressChaos, ...
    chaos_spec: dict[str, Any] = Field(default_factory=dict)
    chaos_variants: dict[str, dict[str, Any]] = Field(default_factory=dict)
    root_cause_service: str
    affected_services: list[str]
    mechanism: Mechanism
    bench_variants: list[str] = Field(default_factory=list)
    mode: Literal["default", "targeting"] = "default"
    verify_context: dict[str, Any] = Field(default_factory=dict)
    revert_requires_restart: bool = False
    usable: bool = True
    k8s_only: bool = False
    notes: str = ""

    def chaos_manifest(self, variant: str, name: str, namespace: str, target_namespace: str) -> dict[str, Any]:
        """The Chaos Mesh object for this fault at `variant`, selecting the root-cause service's pods."""
        if self.kind != "chaos" or self.chaos_kind is None:
            raise ValueError(f"{self.flag} is not a Chaos Mesh fault")
        if variant not in self.chaos_variants:
            raise ValueError(f"{self.flag} has no variant {variant!r}; choose from {sorted(self.chaos_variants)}")
        spec = deep_merge(self.chaos_spec, self.chaos_variants[variant])
        spec["selector"] = {"namespaces": [target_namespace],
                            "labelSelectors": {SERVICE_LABEL: self.root_cause_service}}
        return {"apiVersion": CHAOS_API, "kind": self.chaos_kind,
                "metadata": {"name": name, "namespace": namespace,
                             "labels": {"app.kubernetes.io/managed-by": "nightshift"},
                             "annotations": {"nightshift/fault": self.flag, "nightshift/variant": variant}},
                "spec": spec}

    @property
    def default_variant(self) -> str:
        """The variant used when none is given: the strongest bench intensity."""
        if not self.bench_variants:
            raise ValueError(f"{self.flag} has no bench variants (usable={self.usable})")
        return self.bench_variants[-1]


class CatalogError(ValueError):
    pass


class Catalog:
    def __init__(self, faults: dict[str, Fault]):
        self.faults = faults

    @classmethod
    def load(cls, path: Path | None = None) -> Catalog:
        if path is None:
            text = resources.files("nightshift.chaos").joinpath("faults.yaml").read_text(encoding="utf-8")
        else:
            text = Path(path).read_text(encoding="utf-8")
        doc = yaml.safe_load(text)
        faults = {name: Fault(flag=name, **spec) for name, spec in doc["faults"].items()}
        for template, t in (doc.get("chaos") or {}).items():
            for service, affected in t["targets"].items():
                name = f"{template}@{service}"
                faults[name] = Fault(
                    flag=name, kind="chaos", k8s_only=True, root_cause_service=service,
                    affected_services=[service, *affected], mechanism=t["mechanism"],
                    bench_variants=list(t["variants"]), chaos_kind=t["kind"], chaos_spec=t["spec"],
                    chaos_variants=t["variants"], revert_requires_restart=t.get("revert_requires_restart", False),
                    usable=t.get("usable", True), notes=t.get("notes", ""))
        return cls(faults)

    def __contains__(self, flag: str) -> bool:
        return flag in self.faults

    def __iter__(self):
        return iter(self.faults.values())

    def get(self, flag: str) -> Fault:
        try:
            return self.faults[flag]
        except KeyError:
            raise CatalogError(f"unknown fault flag {flag!r}; known: {', '.join(sorted(self.faults))}") from None

    def validate_against(self, flag_config: dict[str, Any]) -> list[str]:
        """Return problems between this catalog and a flagd config (empty list = consistent)."""
        problems: list[str] = []
        flags = flag_config.get("flags", {})
        flag_faults = {n: f for n, f in self.faults.items() if f.kind == "flag"}
        for name in sorted(set(flags) - set(flag_faults)):
            problems.append(f"flag {name!r} is in the flagd config but not in the catalog")
        for name in sorted(set(flag_faults) - set(flags)):
            problems.append(f"flag {name!r} is in the catalog but not in the flagd config")
        for name, fault in flag_faults.items():
            spec = flags.get(name)
            if spec is None:
                continue
            variants = spec.get("variants", {})
            if OFF_VARIANT not in variants:
                problems.append(f"flag {name!r} has no {OFF_VARIANT!r} variant")
            for v in fault.bench_variants:
                if v not in variants:
                    problems.append(f"flag {name!r}: bench variant {v!r} not in {sorted(variants)}")
            if fault.mode == "targeting" and "targeting" not in spec:
                problems.append(f"flag {name!r} is mode=targeting but has no targeting rule")
            if fault.usable and not fault.bench_variants:
                problems.append(f"flag {name!r} is usable but has no bench variants")
        return problems
