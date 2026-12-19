"""Baseline health: is the shop healthy enough to start (or end) an episode?

Uses the span metrics the demo's own Grafana dashboards query (traces_span_metrics_*), so the
thresholds mean the same thing as the panels you look at.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path
from typing import Any, Protocol

import httpx
import yaml

from .backends import BackendError


@dataclass
class ServiceHealth:
    service: str
    error_ratio: float | None
    p95_ms: float | None
    problems: list[str] = field(default_factory=list)
    cpu_cores: float | None = None

    @property
    def ok(self) -> bool:
        return not self.problems


@dataclass
class HealthReport:
    services: list[ServiceHealth]

    @property
    def ok(self) -> bool:
        return all(s.ok for s in self.services)

    @property
    def problems(self) -> list[str]:
        return [f"{s.service}: {p}" for s in self.services for p in s.problems]

    def as_dict(self) -> dict[str, Any]:
        return {s.service: {"error_ratio": s.error_ratio, "p95_ms": s.p95_ms, "cpu_cores": s.cpu_cores,
                            "ok": s.ok, "problems": s.problems} for s in self.services}


class HealthChecker(Protocol):
    def check(self) -> HealthReport: ...


@dataclass
class SloConfig:
    window: str
    error_ratio_query: str
    p95_query: str
    defaults: dict[str, float]
    services: dict[str, dict[str, float]]
    cpu_query: str | None = None

    @classmethod
    def load(cls, path: Path | None = None) -> SloConfig:
        if path is None:
            text = resources.files("nightshift.chaos").joinpath("slo.yaml").read_text(encoding="utf-8")
        else:
            text = Path(path).read_text(encoding="utf-8")
        raw = yaml.safe_load(text)
        return cls(window=raw["window"], error_ratio_query=raw["queries"]["error_ratio"],
                   p95_query=raw["queries"]["p95_ms"], defaults=raw["defaults"],
                   services={k: (v or {}) for k, v in raw["services"].items()},
                   cpu_query=raw["queries"].get("cpu_cores"))

    def threshold(self, service: str, key: str) -> float:
        return float(self.services.get(service, {}).get(key, self.defaults[key]))

    def span_kind(self, service: str) -> str:
        return str(self.services.get(service, {}).get("span_kind", "SPAN_KIND_SERVER"))

    def max_cpu(self, service: str) -> float | None:
        v = self.services.get(service, {}).get("max_cpu_cores")
        return None if v is None else float(v)

    def optional(self, service: str) -> bool:
        return bool(self.services.get(service, {}).get("optional", False))


class PrometheusHealthChecker:
    def __init__(self, base_url: str, slo: SloConfig | None = None, timeout_s: float = 10.0,
                 client: httpx.Client | None = None):
        self.base_url = base_url.rstrip("/")
        self.slo = slo or SloConfig.load()
        self.client = client or httpx.Client(timeout=timeout_s)

    def _query(self, promql: str) -> dict[str, float]:
        try:
            resp = self.client.get(f"{self.base_url}/api/v1/query", params={"query": promql})
            resp.raise_for_status()
            body = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise BackendError(f"Prometheus query failed: {exc}") from exc
        if body.get("status") != "success":
            raise BackendError(f"Prometheus error: {body.get('error')}")
        out: dict[str, float] = {}
        for item in body["data"]["result"]:
            service = item["metric"].get("service_name", "?")
            try:
                value = float(item["value"][1])
            except (TypeError, ValueError):
                continue
            if value == value:  # drop NaN (no traffic in the window)
                out[service] = value
        return out

    def check(self) -> HealthReport:
        w = self.slo.window
        errors: dict[str, dict[str, float]] = {}
        p95: dict[str, dict[str, float]] = {}
        for kind in dict.fromkeys(self.slo.span_kind(s) for s in self.slo.services):  # one query pair per kind
            errors[kind] = self._query(self.slo.error_ratio_query.format(window=w, span_kind=kind))
            p95[kind] = self._query(self.slo.p95_query.format(window=w, span_kind=kind))
        cpu: dict[str, float] = {}
        if self.slo.cpu_query and any(self.slo.max_cpu(s) is not None for s in self.slo.services):
            try:  # a supplementary signal: if this build has no container CPU metric, skip it
                cpu = self._query(self.slo.cpu_query.format(window=w))
            except BackendError:
                cpu = {}
        report = []
        for service in self.slo.services:
            kind = self.slo.span_kind(service)
            sh = ServiceHealth(service, errors[kind].get(service), p95[kind].get(service))
            if sh.error_ratio is None and sh.p95_ms is None and not self.slo.optional(service):
                sh.problems.append("no span metrics in window (service down, or no traffic?)")
            max_err = self.slo.threshold(service, "max_error_ratio")
            max_p95 = self.slo.threshold(service, "max_p95_ms")
            if sh.error_ratio is not None and sh.error_ratio > max_err:
                sh.problems.append(f"error ratio {sh.error_ratio:.3f} > {max_err}")
            if sh.p95_ms is not None and sh.p95_ms > max_p95:
                sh.problems.append(f"p95 {sh.p95_ms:.0f} ms > {max_p95:.0f} ms")
            max_cpu = self.slo.max_cpu(service)
            if max_cpu is not None:
                sh.cpu_cores = cpu.get(service)
                if sh.cpu_cores is not None and sh.cpu_cores > max_cpu:
                    sh.problems.append(f"cpu {sh.cpu_cores:.2f} cores > {max_cpu:g}")
            report.append(sh)
        return HealthReport(report)
