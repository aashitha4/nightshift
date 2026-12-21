"""RED (rate, errors, duration) and saturation anomalies per service, and the order they appeared in.

Windows look back from "now" (the alert, in replay) and never use injection times, which the agent must not
know: points older than `baseline_gap_s` are the baseline; the incident value is the mean of the last
`incident_points` points, which must be fresh (within `fresh_s` of now). The alert fires at the first breach of
a 5-minute rate window, so at "now" often only the last 15-second point shows the incident (wave 1: checkout's
error ratio was 0.000 until 24 s before one alert, then 0.145); the incident value is that short on purpose.
The gap keeps the baseline free of the incident's smear.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from ..evidence import Evidence
from .stats import change_point, robust_shift

Row = dict[str, Any]
Series = list[tuple[float, float]]

# Observability and cluster plumbing: their own load moves with every incident and says nothing about it.
IGNORE = {"jaeger", "otel-collector", "otel-collector-agent", "prometheus", "grafana", "opensearch", "coredns",
          "local-path-provisioner", "metrics-server", "traefik", "svclb-traefik", "flagd", "flagd-ui"}


def service_of(labels: dict[str, Any]) -> str | None:
    for key in ("service_name", "k8s_container_name", "service"):
        if labels.get(key):
            return str(labels[key])
    pod = labels.get("k8s_pod_name")
    if pod:  # deployment pods are <service>-<replicaset hash>-<pod hash>
        parts = str(pod).rsplit("-", 2)
        return parts[0] if len(parts) == 3 else str(pod)
    return None


@dataclass(frozen=True)
class SignalRule:
    unit: str
    floor_abs: float
    floor_rel: float
    matters: Callable[[float, float], bool]   # (baseline, incident) -> practically significant
    what: str


RULES: dict[str, SignalRule] = {
    "errors": SignalRule("ratio", 0.002, 0.05, lambda b, i: i >= 0.01 and i - b >= 0.005, "error ratio"),
    "p95": SignalRule("ms", 25.0, 0.10, lambda b, i: i >= 1.5 * b and i - b >= 50, "p95 latency"),
    "rate": SignalRule("calls/s", 0.02, 0.10, lambda b, i: abs(i - b) >= max(0.3 * b, 0.05), "request rate"),
    "cpu": SignalRule("cores", 0.005, 0.05, lambda b, i: i - b >= 0.05 and i >= 1.5 * b, "CPU"),
    "memory": SignalRule("MB", 2.0, 0.02, lambda b, i: i >= 1.15 * b and i - b >= 10, "memory"),
    "gc": SignalRule("s/s", 0.001, 0.05, lambda b, i: i >= 2 * b and i - b >= 0.005, "GC time"),
    "lag": SignalRule("records", 5.0, 0.10, lambda b, i: i >= 2 * b and i - b >= 50, "consumer lag"),
}
QUERIES = {"errors": "span_calls_rate", "rate": "span_calls_rate", "p95": "span_p95_ms", "cpu": "k8s_pod_cpu",
           "memory": "k8s_pod_memory", "gc": "jvm_gc_duration_rate", "lag": "kafka_consumer_lag",
           "restarts": "k8s_restarts"}
_ENTRY_KINDS = ("SPAN_KIND_SERVER", "SPAN_KIND_CONSUMER")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def signals(rows: Iterable[Row]) -> dict[tuple[str, str], Series]:
    """Per-service signal series from the bundle's metric rows (summed per timestamp)."""
    acc: dict[tuple[str, str], dict[float, float]] = defaultdict(lambda: defaultdict(float))
    calls: dict[str, dict[float, list[float]]] = defaultdict(lambda: defaultdict(lambda: [0.0, 0.0]))
    p95: dict[tuple[str, str], dict[float, float]] = defaultdict(dict)
    restarts: dict[str, dict[float, float]] = defaultdict(lambda: defaultdict(float))
    for r in rows:
        labels = json.loads(r["labels"])
        svc = service_of(labels)
        if not svc or svc in IGNORE or r["value"] != r["value"]:  # NaN from an empty histogram
            continue
        q, ts, v = r["query"], r["ts"], float(r["value"])
        if q == "span_calls_rate" and labels.get("span_kind") in _ENTRY_KINDS:
            calls[svc][ts][0] += v
            if labels.get("status_code") == "STATUS_CODE_ERROR":
                calls[svc][ts][1] += v
        elif q == "span_p95_ms" and labels.get("span_kind") in _ENTRY_KINDS:
            p95[(svc, labels["span_kind"])][ts] = v
        elif q == "k8s_pod_cpu":
            acc[(svc, "cpu")][ts] += v
        elif q == "k8s_pod_memory":
            acc[(svc, "memory")][ts] += v / 1e6
        elif q == "jvm_gc_duration_rate":
            acc[(svc, "gc")][ts] += v
        elif q == "kafka_consumer_lag" and labels.get("__name__", "").startswith("kafka_consumer_records_lag"):
            acc[(svc, "lag")][ts] = max(acc[(svc, "lag")][ts], v)
        elif q == "k8s_restarts":
            restarts[svc][ts] += v
    for svc, by_ts in calls.items():
        acc[(svc, "rate")] = {t: total for t, (total, _) in by_ts.items()}
        acc[(svc, "errors")] = {t: err / total for t, (total, err) in by_ts.items() if total > 0}
    for (svc, kind), by_ts in sorted(p95.items()):
        if kind == "SPAN_KIND_SERVER" or (svc, "p95") not in acc:  # server latency wins over consumer
            acc[(svc, "p95")] = by_ts
    for svc, by_ts in restarts.items():
        acc[(svc, "restarts")] = by_ts
    return {k: sorted(v.items()) for k, v in acc.items() if v}


def metric_anomalies(rows: Iterable[Row], now: datetime, *, incident_points: int = 2, fresh_s: float = 60,
                     baseline_gap_s: float = 360,
                     min_z: float = 4.0, query: dict[str, Any] | None = None) -> list[Evidence]:
    """Signals whose incident median moved far (robust z) and meaningfully from the baseline, strongest first."""
    cut_b, cut_i, end = now.timestamp() - baseline_gap_s, now.timestamp() - fresh_s, now.timestamp()
    series = signals(rows)
    found: list[tuple[float, Evidence]] = []
    for (svc, sig), pts in sorted(series.items()):
        pts = [(t, v) for t, v in pts if t <= end]
        base = [v for t, v in pts if t <= cut_b]
        recent = [(t, v) for t, v in pts if t > cut_b][-incident_points:]
        inc = [sum(v for _, v in recent) / len(recent)] if recent and recent[-1][0] > cut_i else []
        q = {**(query or {}), "metric": QUERIES[sig], "service": svc, "signal": sig,
             "baseline": f"until {_iso(cut_b)}",
             "incident": f"mean of the last {incident_points} points to {_iso(end)}"}
        if sig == "restarts":
            if base and inc and recent[-1][1] > max(base):
                n = recent[-1][1] - max(base)
                onset = next(t for t, v in pts if t > cut_b and v > max(base))
                found.append((1e6, Evidence("metrics", svc, "restarts",
                                            f"{svc} containers restarted {n:.0f} time(s) since {_iso(onset)}",
                                            {"restarts": n, "onset": _iso(onset)}, q)))
            continue
        if len(base) < 3:
            continue
        rule = RULES[sig]
        if not inc:  # the series stopped reporting: a service that was serving and went silent
            if sig == "rate" and min(base) > 0.05:
                last = pts[-1][0]
                found.append((1e5, Evidence("metrics", svc, "rate",
                                            f"{svc} stopped reporting requests after {_iso(last)} "
                                            f"(baseline {sorted(base)[len(base) // 2]:.2f} calls/s)",
                                            {"baseline": sorted(base)[len(base) // 2], "incident": None,
                                             "unit": rule.unit, "onset": _iso(last)}, q)))
            continue
        shift = robust_shift(base, inc, rule.floor_abs, rule.floor_rel)
        # Traffic draining away (a dead consumer, a service nobody can reach) fades out through the 5m window
        # and rarely reaches min_z by the first alert; losing three quarters of it is enough on its own.
        draining = sig == "rate" and shift.baseline > 0.05 and shift.incident <= 0.25 * shift.baseline
        if (abs(shift.z) < min_z and not (draining and abs(shift.z) >= 2)) or not rule.matters(shift.baseline,
                                                                                              shift.incident):
            continue
        onset = change_point([(t, v) for t, v in pts if t > cut_b - 300])
        direction = "rose" if shift.incident > shift.baseline else "fell"
        def fmt(x: float, unit: str = rule.unit) -> str:
            return f"{x:.3f}" if unit == "ratio" else f"{x:.0f}" if abs(x) >= 100 else f"{x:.2f}"
        claim = (f"{svc} {rule.what} {direction} from {fmt(shift.baseline)} to {fmt(shift.incident)} {rule.unit} "
                 f"(robust z {shift.z:+.1f})" + (f", starting about {_iso(onset)}" if onset else ""))
        found.append((abs(shift.z), Evidence("metrics", svc, sig, claim,
                                             {"baseline": shift.baseline, "incident": shift.incident,
                                              "z": round(shift.z, 2), "unit": rule.unit,
                                              "onset": _iso(onset) if onset else None}, q)))
    found.sort(key=lambda fe: (-min(fe[0], 1e7), fe[1].service, fe[1].signal))
    return [e for _, e in found]


def first_anomaly_order(anomalies: list[Evidence], edges: list[dict[str, Any]],
                        query: dict[str, Any] | None = None) -> Evidence | None:
    """Anomalous services in the order their anomalies began, and which of them have no anomalous callee.

    Symptoms travel up the call graph (a slow database makes its callers slow), so an anomalous service none
    of whose callees is anomalous is where a chain of symptoms bottoms out: a root-cause candidate.
    """
    if not anomalies:
        return None
    first: dict[str, tuple[str, list[str]]] = {}
    for e in anomalies:
        onset = e.data.get("onset") or "9999"
        t, sigs = first.get(e.service, ("9999", []))
        first[e.service] = (min(t, onset), sigs + [e.signal])
    callees: dict[str, set[str]] = defaultdict(set)
    for edge in edges:
        callees[edge["from"]].add(edge["to"])

    def reaches_anomalous(svc: str, seen: set[str]) -> bool:
        for c in callees.get(svc, ()):
            if c in seen:
                continue
            seen.add(c)
            if c in first or reaches_anomalous(c, seen):
                return True
        return False

    order = sorted(first.items(), key=lambda kv: (kv[1][0], kv[0]))
    candidates = [s for s, _ in order if not reaches_anomalous(s, {s})]
    head = candidates[0] if candidates else order[0][0]
    claim = (f"anomalies began in this order: {', '.join(s for s, _ in order[:6])}; "
             f"no anomalous callee: {', '.join(candidates) or 'none'}")
    return Evidence("topology", head, "first_anomaly", claim,
                    {"order": [{"service": s, "onset": None if t == "9999" else t, "signals": sorted(set(sg))}
                               for s, (t, sg) in order],
                     "candidates": candidates, "edges": len(edges)},
                    {**(query or {}), "analyzer": "first_anomaly_order"})
