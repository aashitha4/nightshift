"""The read tools obs-mcp exposes, as plain functions over a TelemetrySource.

Every tool looks back from the source's "now" (the alert time in replay), takes only templated arguments
(a metric is chosen by name from metrics.yaml, never as free PromQL), and returns small, sorted, JSON-ready
results, so the same call on the same data always gives byte-identical output.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from typing import Any

from ..bench.exporters import MetricSpec, topology
from .source import Row, TelemetrySource

MAX_MINUTES = 60
SEVERITIES = ("TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR", "ERR", "CRITICAL", "FATAL")
_RANK = {"TRACE": 0, "DEBUG": 1, "INFO": 2, "WARN": 3, "WARNING": 3, "ERROR": 4, "ERR": 4, "CRITICAL": 5,
         "FATAL": 5}


class ToolError(ValueError):
    """Bad tool arguments; the message is safe to show to the caller."""


def _service_of(labels: dict[str, Any]) -> str | None:
    for key in ("service_name", "k8s_container_name", "service"):
        if labels.get(key):
            return str(labels[key])
    pod = labels.get("k8s_pod_name")
    if pod:  # deployment pods are <service>-<replicaset hash>-<pod hash>
        parts = str(pod).rsplit("-", 2)
        return parts[0] if len(parts) == 3 else str(pod)
    return None


class ObsTools:
    def __init__(self, source: TelemetrySource, spec: MetricSpec | None = None):
        self.source = source
        self.spec = spec or MetricSpec.load()

    # ------------------------------------------------------------------ helpers
    def _window(self, minutes: int) -> tuple[datetime, datetime]:
        if not isinstance(minutes, int) or not 1 <= minutes <= MAX_MINUTES:
            raise ToolError(f"minutes must be an integer from 1 to {MAX_MINUTES}")
        now = self.source.now()
        return now - timedelta(minutes=minutes), now

    @staticmethod
    def _iso(ts: float) -> str:
        return datetime.fromtimestamp(ts, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    # ------------------------------------------------------------------ tools
    def get_alert(self) -> dict[str, Any] | None:
        """The page that started the investigation."""
        return self.source.alert()

    def list_metrics(self) -> list[str]:
        return sorted(self.spec.queries)

    def query_metric(self, name: str, service: str | None = None, minutes: int = 30) -> list[dict[str, Any]]:
        """One named metric (see list_metrics), optionally for one service, as series of [time, value]."""
        if name not in self.spec.queries:
            raise ToolError(f"unknown metric {name!r}; choose one of {', '.join(self.list_metrics())}")
        start, end = self._window(minutes)
        series: dict[str, list[tuple[float, float]]] = defaultdict(list)
        for r in self.source.metrics(start, end):
            if r["query"] != name:
                continue
            labels = json.loads(r["labels"])
            if service is not None and _service_of(labels) != service:
                continue
            series[r["labels"]].append((r["ts"], r["value"]))
        return [{"labels": json.loads(k), "points": [[self._iso(t), round(v, 6)] for t, v in sorted(pts)]}
                for k, pts in sorted(series.items())]

    def search_logs(self, service: str | None = None, contains: str | None = None, min_severity: str = "WARN",
                    minutes: int = 15, limit: int = 50) -> dict[str, Any]:
        """Log lines at or above a severity, newest first, with counts of repeated messages."""
        sev = min_severity.upper()
        if sev not in _RANK:
            raise ToolError(f"min_severity must be one of {', '.join(SEVERITIES)}")
        if not 1 <= limit <= 200:
            raise ToolError("limit must be from 1 to 200")
        start, end = self._window(minutes)
        needle = (contains or "").lower()
        rows = [r for r in self.source.logs(start, end)
                if _RANK.get((r.get("severity") or "").upper(), -1) >= _RANK[sev]
                and (service is None or r["service"] == service)
                and (not needle or needle in (r["message"] or "").lower())]
        rows.sort(key=lambda r: (-r["ts"], r["pod"], r["message"] or ""))
        counts: dict[tuple[str, str], int] = defaultdict(int)
        for r in rows:
            counts[(r["service"], (r["message"] or "")[:200])] += 1
        return {"total": len(rows),
                "lines": [{"time": self._iso(r["ts"]), "service": r["service"], "severity": r["severity"],
                           "trace_id": r["trace_id"], "message": (r["message"] or "")[:500]} for r in rows[:limit]],
                "top_messages": [{"service": s, "message": m, "count": c} for (s, m), c in
                                 sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:10]]}

    def error_traces(self, service: str | None = None, minutes: int = 15, limit: int = 20) -> list[dict[str, Any]]:
        """Traces with error spans, newest first; each lists its error spans in time order."""
        if not 1 <= limit <= 100:
            raise ToolError("limit must be from 1 to 100")
        start, end = self._window(minutes)
        by_trace: dict[str, list[Row]] = defaultdict(list)
        for s in self.source.spans(start, end):
            if s["error"]:
                by_trace[s["trace_id"]].append(s)
        out = []
        for trace_id, spans in by_trace.items():
            if service is not None and all(s["service"] != service for s in spans):
                continue
            spans.sort(key=lambda s: (s["start_us"], s["span_id"]))
            out.append({"trace_id": trace_id, "started": self._iso(spans[0]["start_us"] / 1e6),
                        "error_spans": [{"service": s["service"], "name": s["name"], "kind": s["kind"],
                                         "duration_ms": round(s["duration_us"] / 1000, 1),
                                         "status_message": (s["status_message"] or "")[:300]} for s in spans]})
        out.sort(key=lambda t: (t["started"], t["trace_id"]), reverse=True)
        return out[:limit]

    def service_graph(self, minutes: int = 15) -> dict[str, Any]:
        """Who calls whom, with call and error counts, from spans in the window."""
        start, end = self._window(minutes)
        return topology(self.source.spans(start, end))

    def recent_changes(self, minutes: int = 60) -> list[dict[str, Any]]:
        """Kubernetes events and configuration changes, newest first."""
        start, end = self._window(minutes)
        events = sorted(self.source.events(start, end), key=lambda e: (-e["ts"], e.get("object", "")))
        return [{"time": self._iso(e["ts"]), "type": e.get("type"), "reason": e.get("reason"),
                 "object": e.get("object"), "message": (e.get("message") or "")[:300], "count": e.get("count", 1)}
                for e in events]

    def call(self, tool: str, **args: Any) -> Any:
        """Dispatch by name, for servers and tests. Only the tools above are callable."""
        fn = TOOLS.get(tool)
        if fn is None:
            raise ToolError(f"unknown tool {tool!r}")
        return getattr(self, fn)(**args)


TOOLS = {name: name for name in ("get_alert", "list_metrics", "query_metric", "search_logs", "error_traces",
                                  "service_graph", "recent_changes")}
