"""Trace facts: where errors originate, and which operations got slower (and whether the time is spent in the
callee or on the way to it).

Bundles keep every error span and every span of 1 s or more (from wave 2), but only 1 in 10 of the other OK spans
(hashed on the span id, so unbiased), so complete traces are rare. The analyses use what the sample supports:
  * error origin: in each trace, an error span none of whose children errored is where the error started;
  * slow operations: median duration per (service, operation, kind), baseline vs incident window. For a slow
    client call whose callee's server span is in the sample, the time outside the callee (network, queueing,
    connection setup) is reported separately: a slow call with a fast callee points at the path, not the callee;
  * path delays: the same outside time, added up over every caller and callee pair, names the one service whose
    calls all lose time on the way. One slow operation cannot show that; it takes the comparison between pairs.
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


def path_delays(spans: Iterable[Row], now: datetime, *, incident_s: float = 180, baseline_gap_s: float = 360,
                min_delay_ms: float = 100, factor: float = 5.0, limit: int = 3,
                query: dict[str, Any] | None = None) -> list[Evidence]:
    """Services whose calls lose time between the caller's span and the callee's: the network, or a process too busy
    or paused to pick the call up. A delayed pair could be the fault of either end, so each is put down to the end
    that explains the most delayed pairs and the fewest normal ones."""
    end = now.timestamp() * 1e6
    cut_b, cut_i = end - baseline_gap_s * 1e6, end - incident_s * 1e6
    spans = [s for s in spans if s["start_us"] <= end]
    by_id = {s["span_id"]: s for s in spans}
    base: dict[tuple[str, str], list[float]] = defaultdict(list)
    inc: dict[tuple[str, str], list[tuple[float, float]]] = defaultdict(list)
    for s in spans:
        call = by_id.get(s["parent_span_id"] or "")
        if s["kind"] != "server" or call is None or call["kind"] != "client" or call["service"] == s["service"]:
            continue
        outside = (call["duration_us"] - s["duration_us"]) / 1000
        if outside < 0 or call["service"] in USERS:
            continue                        # the caller gave up before the callee finished, or it is the user's network
        pair = (call["service"], s["service"])
        if call["start_us"] <= cut_b:
            base[pair].append(outside)
        elif call["start_us"] > cut_i:
            inc[pair].append((outside, s["duration_us"] / 1000))
    delayed, normal = set(), set()
    for pair, rows in inc.items():
        lost = median(o for o, _ in rows)
        is_slow = lost >= min_delay_ms and lost >= factor * (median(base[pair]) if base[pair] else 0)
        (delayed if is_slow else normal).add(pair)
    out = []

    def fit(svc: str, left: set[tuple[str, str]]) -> tuple[int, int, int, str]:
        mine = [p for p in left if svc in p]
        return (len(mine) - sum(svc in p for p in normal), sum(p[1] == svc for p in mine),
                sum(len(inc[p]) for p in mine), svc)

    while delayed and len(out) < limit:
        svc = max(fit(x, delayed) for x in {x for p in delayed for x in p})[-1]
        mine = sorted(p for p in delayed if svc in p)
        delayed -= set(mine)
        rows = [r for p in mine for r in inc[p]]
        before = [o for p in mine for o in base[p]]
        lost, own = median(o for o, _ in rows), median(d for _, d in rows)
        peers = sorted({x for p in mine for x in p} - {svc})
        was = f" (was {median(before):.0f} ms)" if before else ""
        out.append(Evidence("traces", svc, "path_delay",
                            f"calls between {svc} and {', '.join(peers)} lose {lost:.0f} ms on the way{was}: time that "
                            f"neither side's own work accounts for, as when {svc}'s network is slow or its process "
                            f"is paused ({len(rows)} call{'s' * (len(rows) != 1)} measured)",
                            {"lost_ms": round(lost, 1),
                             "baseline_lost_ms": round(median(before), 1) if before else None,
                             "answering_ms": round(own, 1), "peers": peers, "samples": len(rows),
                             "baseline_samples": len(before)},
                            {**(query or {}), "analyzer": "path_delays", "incident_s": incident_s}))
    return out
