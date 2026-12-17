"""Fault catalog: maps each flagd flag to the ground truth NightShift is graded against."""

from __future__ import annotations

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
    "not_a_fault",
]

OFF_VARIANT = "off"


class Fault(BaseModel):
    flag: str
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
        raw = yaml.safe_load(text)["faults"]
        return cls({name: Fault(flag=name, **spec) for name, spec in raw.items()})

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
        for name in sorted(set(flags) - set(self.faults)):
            problems.append(f"flag {name!r} is in the flagd config but not in the catalog")
        for name in sorted(set(self.faults) - set(flags)):
            problems.append(f"flag {name!r} is in the catalog but not in the flagd config")
        for name, fault in self.faults.items():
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
