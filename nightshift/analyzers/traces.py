"""Trace facts: where errors originate, and which operations got slower (and whether the time is spent in the
callee or on the way to it).

Bundles keep every error span and every span of 1 s or more (from wave 2), but only 1 in 10 of the other OK spans
(hashed on the span id, so unbiased), so complete traces are rare. The analyses use what the sample supports:
  * error origin: in each trace, an error span none of whose children errored is where the error started;
  * slow operations: median duration per (service, operation, kind), baseline vs incident window. For a slow
    client call whose callee's server span is in the sample, the time outside the callee (network, queueing,
    connection setup) is reported separately: a slow call with a fast callee points at the path, not the callee.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import datetime
from statistics import median
from typing import Any

from ..evidence import Evidence

Row = dict[str, Any]
# Where traffic comes from, not where it fails: their client spans error whenever anything below them does,
# and look like origins whenever the callee's span was not sampled.
USERS = {"load-generator", "frontend-web"}


def error_origins(spans: Iterable[Row], now: datetime, *, window_s: float = 300, min_count: int = 2,
                  limit: int = 5, query: dict[str, Any] | None = None) -> list[Evidence]:
    end = now.timestamp() * 1e6
    start = end - window_s * 1e6
    errors = [s for s in spans if s["error"] and start <= s["start_us"] <= end]
    erroring_parents = {s["parent_span_id"] for s in errors if s["parent_span_id"]}
    origins: Counter[tuple[str, str]] = Counter()
    traces: dict[tuple[str, str], set[str]] = defaultdict(set)
    message: dict[tuple[str, str], str] = {}
    for s in errors:
        if s["span_id"] in erroring_parents or s["service"] in USERS:
            continue  # one of its children errored first, or it is the user seeing the error
        key = (s["service"], s["name"])
        origins[key] += 1
        traces[key].add(s["trace_id"])
        message.setdefault(key, s.get("status_message") or "")
    out = []
    total = sum(origins.values())
    for (svc, op), n in sorted(origins.items(), key=lambda kv: (-kv[1], kv[0])):
        if n < min_count:
            continue
        out.append(Evidence("traces", svc, "error_origin",
                            f"{svc} {op} is where {n} of {total} error chains start "
                            f"({len(traces[(svc, op)])} traces, last {window_s / 60:.0f} min)",
                            {"operation": op, "count": n, "traces": len(traces[(svc, op)]), "of_total": total,
                             "status_message": message[(svc, op)], "example_trace": sorted(traces[(svc, op)])[0]},
                            {**(query or {}), "analyzer": "error_origins", "window_s": window_s}))
        if len(out) >= limit:
            break
    return out


def slow_operations(spans: Iterable[Row], now: datetime, *, incident_s: float = 180, baseline_gap_s: float = 360,
                    min_samples: int = 3, factor: float = 2.0, min_delta_ms: float = 50, limit: int = 8,
                    query: dict[str, Any] | None = None) -> list[Evidence]:
    end = now.timestamp() * 1e6
    cut_b, cut_i = end - baseline_gap_s * 1e6, end - incident_s * 1e6
    spans = [s for s in spans if s["start_us"] <= end]
    children: dict[str, list[Row]] = defaultdict(list)
    for s in spans:
        if s["parent_span_id"]:
            children[s["parent_span_id"]].append(s)
    base: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    inc: dict[tuple[str, str, str], list[Row]] = defaultdict(list)
    for s in spans:
        key = (s["service"], s["name"], s["kind"])
        if s["start_us"] <= cut_b:
            base[key].append(s["duration_us"] / 1000)
        elif s["start_us"] > cut_i:
            inc[key].append(s)
    found = []
    for key, rows in inc.items():
        if len(rows) < min_samples or len(base[key]) < min_samples:
            continue
        b, i = median(base[key]), median(r["duration_us"] / 1000 for r in rows)
        if i < factor * b or i - b < min_delta_ms:
            continue
        svc, op, kind = key
        data: dict[str, Any] = {"operation": op, "kind": kind, "baseline_ms": round(b, 1), "incident_ms": round(i, 1),
                                "baseline_samples": len(base[key]), "incident_samples": len(rows)}
        claim = f"{svc} {kind} {op} median went from {b:.0f} ms to {i:.0f} ms"
        if kind == "client":
            pairs = [(r["duration_us"] / 1000, c) for r in rows for c in children.get(r["span_id"], [])
                     if c["service"] != svc and c["kind"] == "server"]
            if pairs:
                callee = Counter(c["service"] for _, c in pairs).most_common(1)[0][0]
                inside = median(c["duration_us"] / 1000 for _, c in pairs)
                outside = median(d - c["duration_us"] / 1000 for d, c in pairs)
                data.update({"callee": callee, "callee_server_ms": round(inside, 1),
                             "outside_callee_ms": round(outside, 1), "paired_samples": len(pairs)})
                where = "outside" if outside > inside else "inside"
                claim += (f"; {callee} itself took {inside:.0f} ms of it, {outside:.0f} ms was spent outside "
                          f"{callee}'s server span (most of the time is {where} the callee)")
        found.append((i - b, Evidence("traces", svc, "slow_operation", claim, data,
                                      {**(query or {}), "analyzer": "slow_operations",
                                       "incident_s": incident_s})))
    found.sort(key=lambda de: (-de[0], de[1].service, de[1].data["operation"]))
    return [e for _, e in found[:limit]]
