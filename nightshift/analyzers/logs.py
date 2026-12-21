"""Log templates: mask the variable parts of each line, then compare how often each template appears.

A Drain-style template (spec 6.5) without the dependency: ids, numbers, addresses, durations and quoted values
are masked, so "failed to charge card 4f2a…: timeout after 503ms" and its siblings count as one template. A
template that is new in the incident window, or much more frequent than in the baseline, at WARN or above,
becomes a fact.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Any

from ..evidence import Evidence

Row = dict[str, Any]
_RANK = {"TRACE": 0, "DEBUG": 1, "INFO": 2, "WARN": 3, "WARNING": 3, "ERROR": 4, "ERR": 4, "CRITICAL": 5,
         "FATAL": 5}
_MASKS = [
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<uuid>"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?"), "<time>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b"), "<ip>"),
    (re.compile(r"\b[0-9a-f]{12,}\b", re.I), "<hex>"),
    (re.compile(r"\b[A-Z0-9]{10}\b"), "<id>"),                       # product ids like 1YMWWN1N4O
    (re.compile(r"\"[^\"]{0,200}\"|'[^']{0,200}'"), "<str>"),
    (re.compile(r"\b\d+(?:\.\d+)?(?:ms|s|us|µs|ns|m|h|%|MB|KB|GB|B)?\b"), "<n>"),
]


def template(message: str) -> str:
    t = (message or "").strip()
    for pattern, mask in _MASKS:
        t = pattern.sub(mask, t)
    return re.sub(r"\s+", " ", t)[:200]


def log_patterns(rows: Iterable[Row], now: datetime, *, incident_s: float = 180, baseline_gap_s: float = 360,
                 min_severity: str = "WARN", min_count: int = 3, ratio: float = 5.0, limit: int = 10,
                 query: dict[str, Any] | None = None) -> list[Evidence]:
    """Templates at or above min_severity that are new, or `ratio` times more frequent (per minute), in the
    incident window than in the baseline. Most frequent first."""
    end = now.timestamp()
    cut_b, cut_i = end - baseline_gap_s, end - incident_s
    floor = _RANK[min_severity.upper()]
    base: Counter[tuple[str, str]] = Counter()
    inc: Counter[tuple[str, str]] = Counter()
    example: dict[tuple[str, str], Row] = {}
    first_b = None
    for r in rows:
        if r["ts"] > end or _RANK.get((r.get("severity") or "").upper(), -1) < floor:
            continue
        key = (r["service"], template(r["message"] or ""))
        if r["ts"] <= cut_b:
            base[key] += 1
            first_b = r["ts"] if first_b is None else min(first_b, r["ts"])
        elif r["ts"] > cut_i:
            inc[key] += 1
            example.setdefault(key, r)
    base_min = max((cut_b - first_b) / 60, 1.0) if first_b is not None else 1.0
    inc_min = incident_s / 60
    found = []
    for key, n in inc.items():
        if n < min_count:
            continue
        rate_b, rate_i = base[key] / base_min, n / inc_min
        if base[key] and rate_i < ratio * rate_b:
            continue
        svc, tpl = key
        ex = example[key]
        status = "new" if not base[key] else f"{rate_i / rate_b:.0f}x the baseline rate"
        found.append(Evidence("logs", svc, "template",
                              f"{svc}: a log template at {ex['severity']} appeared {n} times in the last "
                              f"{incident_s / 60:.0f} min ({status})",
                              {"template": tpl, "example": ex["message"] or "", "severity": ex["severity"],
                               "incident_count": n, "baseline_per_min": round(rate_b, 3),
                               "incident_per_min": round(rate_i, 3)},
                              {**(query or {}), "analyzer": "log_patterns", "min_severity": min_severity}))
    found.sort(key=lambda e: (-e.data["incident_count"], e.service, e.data["template"]))
    return found[:limit]


def template_counts(rows: Iterable[Row]) -> dict[str, Counter[str]]:
    """Per service, how often each template appears (for tests and the specialists' summaries)."""
    out: dict[str, Counter[str]] = defaultdict(Counter)
    for r in rows:
        out[r["service"]][template(r["message"] or "")] += 1
    return out
