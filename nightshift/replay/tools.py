"""The read tools obs-mcp exposes, as plain functions over a TelemetrySource.

Every tool looks back from the source's "now" (the alert time in replay), takes only templated arguments
(a metric is chosen by name from metrics.yaml, never as free PromQL), and returns small, sorted, JSON-ready
results, so the same call on the same data always gives byte-identical output.

Two kinds of tool: the raw ones (query_metric, search_logs, error_traces, service_graph) are for looking around;
the analysis ones (top_anomalies, trace_critical_path, log_patterns, recent_changes, get_runbook) return
Evidence, facts with an `ev:` ID that a report can cite. Only cited evidence counts in grading.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from functools import cache
from importlib import resources
from typing import Any

import yaml

from ..analyzers.logs import log_patterns
from ..analyzers.red import first_anomaly_order, metric_anomalies
from ..analyzers.traces import error_origins, path_delays, slow_operations
from ..bench.exporters import MetricSpec, topology
from ..evidence import Evidence
from .source import Row, SourceUnavailableError, TelemetrySource

MAX_MINUTES = 60
SEVERITIES = ("TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR", "ERR", "CRITICAL", "FATAL")
_RANK = {"TRACE": 0, "DEBUG": 1, "INFO": 2, "WARN": 3, "WARNING": 3, "ERROR": 4, "ERR": 4, "CRITICAL": 5,
         "FATAL": 5}


@cache
def runbooks() -> dict[str, Any]:
    return yaml.safe_load(resources.files("nightshift.replay").joinpath("runbooks.yaml").read_text("utf-8"))


class ToolError(ValueError):
    """Bad tool arguments; the message is safe to show to the caller."""


class SourceDownError(ToolError):
    """The backend behind a tool did not answer; the call may work later."""

    def __init__(self, e: SourceUnavailableError):
        super().__init__(f"{SOURCE_DOWN}: {e}")


SOURCE_DOWN = "source unavailable"


def _service_of(labels: dict[str, Any]) -> str | None:
    for key in ("service_name", "k8s_container_name", "service"):
        if labels.get(key):
            return str(labels[key])
    pod = labels.get("k8s_pod_name")
    if pod:  # deployment pods are <service>-<replicaset hash>-<pod hash>
        parts = str(pod).rsplit("-", 2)
        return parts[0] if len(parts) == 3 else str(pod)
    return None


def _object_service(obj: str) -> str:
    """The service a Kubernetes event's object belongs to: Pod/cart-5d9-x2 -> cart, config/cfg-... -> config."""
    kind, _, name = obj.partition("/")
    if not name:
        return "cluster"
    if kind == "config":
        return "config"
    if kind == "Pod":
        return _service_of({"k8s_pod_name": name}) or name
    if kind == "ReplicaSet":
        return name.rsplit("-", 1)[0]
    return name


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
        return [{"labels": json.loads(k), "points": [[self._iso(t), round(float(v), 6)] for t, v in sorted(pts)]}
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
        """Kubernetes events and configuration changes, newest first, each citable."""
        start, end = self._window(minutes)
        events = sorted(self.source.events(start, end), key=lambda e: (-e["ts"], e.get("object", "")))
        out = []
        for e in events:
            obj = e.get("object") or ""
            svc = _object_service(obj)
            data = {"time": self._iso(e["ts"]), "type": e.get("type"), "reason": e.get("reason"), "object": obj,
                    "message": (e.get("message") or "")[:300], "count": e.get("count", 1)}
            out.append(Evidence("changes", svc, (e.get("reason") or "event").lower(),
                                f"{e.get('reason') or 'event'} on {obj or 'the cluster'} at {data['time']}", data,
                                {"tool": "recent_changes", "minutes": minutes}).as_dict())
        return out

    # ------------------------------------------------------------------ analysis tools (return Evidence)
    def top_anomalies(self, minutes: int = 30, limit: int = 10) -> dict[str, Any]:
        """Per-service RED and saturation signals that moved most against their own baseline (robust z-scores),
        strongest first, and the order anomalies began along the call graph."""
        if not 1 <= limit <= 30:
            raise ToolError("limit must be from 1 to 30")
        if not isinstance(minutes, int) or not 15 <= minutes <= MAX_MINUTES:
            raise ToolError(f"minutes must be an integer from 15 to {MAX_MINUTES} (a baseline is needed)")
        start, now = self._window(minutes)
        q = {"tool": "top_anomalies", "minutes": minutes}
        found = metric_anomalies(self.source.metrics(start, now), now, query=q)
        out = {"anomalies": [e.as_dict() for e in found[:limit]], "more": max(len(found) - limit, 0), "order": None}
        try:
            graph = topology(self.source.spans(now - timedelta(minutes=15), now))
        except SourceUnavailableError:           # the anomalies stand without traces; only their order needs a graph
            return {**out, "missing": ["traces"]}
        order = first_anomaly_order(found, graph["edges"], query=q)
        return {**out, "order": order.as_dict() if order else None}

    def trace_critical_path(self, service: str | None = None, minutes: int = 15) -> dict[str, Any]:
        """Where error chains start, which operations got slower than in the baseline (with how much of a slow
        call's time is spent inside the callee), and whose calls lose time on the way between services."""
        start, now = self._window(minutes)
        spans = self.source.spans(start, now)
        q = {"tool": "trace_critical_path", "service": service, "minutes": minutes}
        origins = error_origins(spans, now, query=q)
        slow = slow_operations(spans, now, query=q)
        delays = path_delays(spans, now, query=q)
        if service is not None:
            origins = [e for e in origins if e.service == service]
            slow = [e for e in slow if e.service == service or e.data.get("callee") == service]
            delays = [e for e in delays if e.service == service or service in e.data["peers"]]
        return {"error_origins": [e.as_dict() for e in origins], "slow_operations": [e.as_dict() for e in slow],
                "path_delays": [e.as_dict() for e in delays]}

    def log_patterns(self, service: str | None = None, min_severity: str = "WARN", minutes: int = 15) -> list[Any]:
        """Log templates (variable parts masked) that are new, or far more frequent, in the last minutes."""
        sev = min_severity.upper()
        if sev not in _RANK:
            raise ToolError(f"min_severity must be one of {', '.join(SEVERITIES)}")
        start, now = self._window(minutes)
        rows = [r for r in self.source.logs(start, now) if service is None or r["service"] == service]
        q = {"tool": "log_patterns", "service": service, "minutes": minutes}
        return [e.as_dict() for e in log_patterns(rows, now, min_severity=sev, query=q)]

    def get_runbook(self, service: str) -> dict[str, Any]:
        """The team's runbook for a service: what it does, what it depends on, usual failures, safe first moves."""
        books = runbooks()
        if not isinstance(service, str) or not service or len(service) > 64:
            raise ToolError("service must be a service name")
        book = books.get(service)
        data = {"service": service, "known": book is not None, **(book or books["default"])}
        return Evidence("runbook", service, "runbook", f"runbook for {service}", data,
                        {"tool": "get_runbook", "service": service}).as_dict()

    def call(self, tool: str, **args: Any) -> Any:
        """Dispatch by name, for servers and tests. Only the tools above are callable."""
        fn = TOOLS.get(tool)
        if fn is None:
            raise ToolError(f"unknown tool {tool!r}")
        try:
            return getattr(self, fn)(**args)
        except SourceUnavailableError as e:
            raise SourceDownError(e) from None


TOOLS = {name: name for name in ("get_alert", "list_metrics", "query_metric", "search_logs", "error_traces",
                                  "service_graph", "recent_changes", "top_anomalies", "trace_critical_path",
                                  "log_patterns", "get_runbook")}
