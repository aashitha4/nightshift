"""The policy engine: plain rules over a proposed action. It never reads model-written text (reason, rationale),
so no sentence in a log line or a verdict can talk it into anything."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

ALLOW, REVIEW, DENY = "allow", "review", "deny"


@dataclass
class Facts:
    """What the control plane knows for itself, gathered by code when a proposal arrives."""
    evidence_services: list[str]                 # the service of each cited id that was served and still verifies
    unverified: int = 0                          # cited ids that did not check out
    writes_this_incident: int = 0
    seconds_since_service_write: float | None = None
    service_exists: bool = True
    replicas: int | None = None                  # current replicas, for scale_deployment


@dataclass
class Decision:
    effect: str
    rule: str
    detail: str
    checked: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Policy:
    actions: list[str]
    protected: dict[str, list[str]]
    min_confidence: float
    max_writes_per_incident: int
    cooldown_s: float
    max_replicas: int
    approval_ttl_s: float

    @classmethod
    def load(cls, path: Path | None = None) -> Policy:
        text = (Path(path).read_text(encoding="utf-8") if path else
                resources.files("nightshift.remediation").joinpath("policy.yaml").read_text("utf-8"))
        return cls(**yaml.safe_load(text))

    def decide(self, action: str, service: str, confidence: float, facts: Facts) -> Decision:
        """Hard rules first; the first one that objects decides. A review never hides a deny."""
        kind = next((k for k, names in self.protected.items() if service in names), None)
        rules: list[tuple[str, str, bool, str]] = [
            ("action-allow-list", DENY, action not in self.actions, f"{action} is not an allowed action"),
            ("protected-service", DENY, kind is not None,
             f"{service} is a protected {(kind or '').replace('_', ' ')}"),
            ("known-service", DENY, not facts.service_exists, f"{service} is not a deployment here"),
            ("signed-evidence", DENY, facts.unverified > 0 or not facts.evidence_services,
             f"{facts.unverified} cited id(s) do not verify" if facts.unverified else "no evidence cited"),
            ("evidence-about-target", DENY, service not in facts.evidence_services,
             f"no verified evidence is about {service}, the service to change"),
            ("replica-limit", DENY, action == "scale_deployment" and (facts.replicas or 0) >= self.max_replicas,
             f"already at {facts.replicas} replicas (limit {self.max_replicas})"),
            ("service-cooldown", DENY, facts.seconds_since_service_write is not None
             and facts.seconds_since_service_write < self.cooldown_s,
             f"{service} was changed {facts.seconds_since_service_write or 0:.0f}s ago "
             f"(cool-down {self.cooldown_s:.0f}s)"),
            ("one-write-per-incident", REVIEW, facts.writes_this_incident >= self.max_writes_per_incident,
             f"{facts.writes_this_incident} write(s) already made for this incident"),
            ("confidence-floor", REVIEW, not confidence >= self.min_confidence,
             f"confidence {confidence:.2f} is below {self.min_confidence}"),
        ]
        checked = []
        for name, effect, hit, detail in rules:
            checked.append(name)
            if hit:
                return Decision(effect, name, detail, checked)
        return Decision(ALLOW, "all-rules-passed", f"{action} on {service} passed {len(rules)} rules", checked)
