"""Pull telemetry for one episode window out of the running system.

Prometheus -> metric rows, Jaeger -> span rows (all error spans, all spans of 1 s or more, a deterministic 10 %
of the other OK spans),
kubectl -> pod log lines, Kubernetes events and image digests. Every exporter returns plain dicts so the
bundle writer and the tests never depend on a live cluster.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import resources
from typing import Any

import httpx
import yaml

from ..chaos.backends import BackendError

# Per request: give up on a silent connection fast. Per export: a time budget, so a slow backend (an
# overloaded runner, a flooded shop) costs part of a bundle, never hours of a shard.
HTTP_TIMEOUT = httpx.Timeout(30.0, connect=5.0)

Row = dict[str, Any]


def _ts(dt: datetime) -> float:
    return dt.timestamp()


# --------------------------------------------------------------------------- Prometheus


@dataclass
class MetricSpec:
    step_s: int
    queries: dict[str, str]

    @classmethod
    def load(cls) -> MetricSpec:
        raw = yaml.safe_load(resources.files("nightshift.bench").joinpath("metrics.yaml").read_text("utf-8"))
        return cls(step_s=int(raw["step_s"]), queries=dict(raw["queries"]))


class PrometheusExporter:
    def __init__(self, base_url: str, spec: MetricSpec | None = None, client: httpx.Client | None = None):
        self.base_url = base_url.rstrip("/")
        self.spec = spec or MetricSpec.load()
        self.client = client or httpx.Client(timeout=HTTP_TIMEOUT)

    def _get(self, path: str, params: dict[str, Any]) -> Any:
        try:
            resp = self.client.get(f"{self.base_url}{path}", params=params)
            body = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise BackendError(f"Prometheus {path} failed: {exc}") from exc
        if resp.status_code >= 400 or body.get("status") != "success":
            raise BackendError(f"Prometheus {path} {resp.status_code}: {body.get('errorType')}: {body.get('error')}")
        return body["data"]

    def export(self, start: datetime, end: datetime) -> tuple[list[Row], dict[str, int], list[str]]:
        """Rows (ts, query, labels, value); series count per query (0 = not on this build); and errors.
        A query Prometheus rejects is reported and skipped, so one bad query can't empty the whole bundle."""
        rows: list[Row] = []
        counts: dict[str, int] = {}
        errors: list[str] = []
        for name, promql in self.spec.queries.items():
            try:
                data = self._get("/api/v1/query_range", {"query": promql, "start": _ts(start), "end": _ts(end),
                                                          "step": self.spec.step_s})
            except BackendError as exc:
                counts[name] = -1
                errors.append(f"metrics/{name}: {exc}"[:400])
                continue
            counts[name] = len(data["result"])
            for series in data["result"]:
                labels = json.dumps(series["metric"], sort_keys=True)
                for t, v in series["values"]:
                    value = float(v)
                    if value == value:  # drop NaN
                        rows.append({"ts": float(t), "query": name, "labels": labels, "value": value})
        return rows, counts, errors

    def metric_names(self) -> list[str]:
        return list(self._get("/api/v1/label/__name__/values", {}))


# --------------------------------------------------------------------------- Jaeger


SLOW_SPAN_US = 1_000_000


def _keep_ok_span(span_id: str, rate: int = 10, duration_us: int = 0) -> bool:
    """Every slow span (1 s or more), plus a deterministic 1-in-`rate` sample of the rest, so re-exporting the
    same window keeps the same spans. Slow spans are kept whole because a slowdown that only some requests
    hit (one shipping route, say) is otherwise sampled away (wave 1, intlShippingSlowdown)."""
    if duration_us >= SLOW_SPAN_US:
        return True
    return int(hashlib.sha1(span_id.encode()).hexdigest()[:8], 16) % rate == 0


def flatten_jaeger(traces: list[dict[str, Any]], ok_rate: int = 10) -> list[Row]:
    rows: list[Row] = []
    for trace in traces:
        processes = {pid: p.get("serviceName", "?") for pid, p in trace.get("processes", {}).items()}
        for sp in trace.get("spans", []):
            tags = {t["key"]: t.get("value") for t in sp.get("tags", [])}
            error = tags.get("error") in (True, "true") or tags.get("otel.status_code") == "ERROR"
            if not error and not _keep_ok_span(sp["spanID"], ok_rate, int(sp.get("duration", 0))):
                continue
            parent = next((r["spanID"] for r in sp.get("references", []) if r.get("refType") == "CHILD_OF"), None)
            rows.append({
                "trace_id": sp["traceID"], "span_id": sp["spanID"], "parent_span_id": parent,
                "service": processes.get(sp.get("processID"), "?"), "name": sp.get("operationName", ""),
                "kind": str(tags.get("span.kind", "")), "start_us": int(sp["startTime"]),
                "duration_us": int(sp["duration"]), "error": bool(error),
                "status_message": str(tags.get("otel.status_description", "") or ""),
                "attributes": json.dumps({k: v for k, v in tags.items() if k not in ("span.kind", "error")},
                                         sort_keys=True, default=str),
            })
    return rows


_KINDS = {1: "internal", 2: "server", 3: "client", 4: "producer", 5: "consumer"}


def _otlp_value(v: dict[str, Any]) -> Any:
    for key in ("stringValue", "boolValue", "intValue", "doubleValue"):
        if key in v:
            return v[key]
    if "arrayValue" in v:
        return [_otlp_value(x) for x in v["arrayValue"].get("values", [])]
    return json.dumps(v, sort_keys=True)


def _otlp_id(raw: str | None) -> str | None:
    """Jaeger's api_v3 JSON sends hex ids; plain grpc-gateway JSON sends base64. Normalise to hex."""
    if not raw:
        return None
    if re.fullmatch(r"[0-9a-fA-F]{16}|[0-9a-fA-F]{32}", raw):
        return raw.lower()
    import base64
    try:
        return base64.b64decode(raw).hex()
    except ValueError:
        return raw


def flatten_otlp(result: dict[str, Any], ok_rate: int = 10) -> list[Row]:
    """api_v3 response ({"result": {"resourceSpans": [...]}}) to the same rows as flatten_jaeger."""
    rows: list[Row] = []
    for rs in (result.get("result") or result).get("resourceSpans", []):
        res = {a["key"]: _otlp_value(a["value"]) for a in rs.get("resource", {}).get("attributes", [])}
        service = str(res.get("service.name", "?"))
        for ss in rs.get("scopeSpans", []):
            for sp in ss.get("spans", []):
                span_id = _otlp_id(sp.get("spanId")) or ""
                status = sp.get("status", {}) or {}
                code = status.get("code")
                error = code in (2, "STATUS_CODE_ERROR", "2")
                start = int(sp.get("startTimeUnixNano", 0))
                duration_us = (int(sp.get("endTimeUnixNano", start)) - start) // 1000
                if not error and not _keep_ok_span(span_id, ok_rate, duration_us):
                    continue
                kind = sp.get("kind")
                kind = _KINDS.get(kind, str(kind or "").replace("SPAN_KIND_", "").lower()) if kind else ""
                attrs = {a["key"]: _otlp_value(a["value"]) for a in sp.get("attributes", [])}
                rows.append({
                    "trace_id": _otlp_id(sp.get("traceId")) or "", "span_id": span_id,
                    "parent_span_id": _otlp_id(sp.get("parentSpanId")), "service": service,
                    "name": sp.get("name", ""), "kind": kind, "start_us": start // 1000,
                    "duration_us": duration_us, "error": error,
                    "status_message": str(status.get("message", "") or ""),
                    "attributes": json.dumps(attrs, sort_keys=True, default=str),
                })
    return rows


class JaegerExporter:
    """Jaeger query service. Finds which HTTP API this build serves (api_v3 or the legacy JSON API, with or
    without the UI base path) on first use, so a Jaeger upgrade doesn't silently lose every trace."""

    CANDIDATES = [("/jaeger/ui/api/v3", "v3"), ("/api/v3", "v3"), ("/jaeger/ui/api", "legacy"), ("/api", "legacy")]

    def __init__(self, base_url: str, client: httpx.Client | None = None, ok_rate: int = 10,
                 limit_error: int = 200, limit_all: int = 300, budget_s: float = 300.0,
                 clock: Any = time.monotonic):
        self.base_url = base_url.rstrip("/")
        self.budget_s, self.clock = budget_s, clock
        self.skipped: list[str] = []  # services the last export had no time left for
        self.client = client or httpx.Client(timeout=HTTP_TIMEOUT)
        self.ok_rate, self.limit_error, self.limit_all = ok_rate, limit_error, limit_all
        self.api: tuple[str, str] | None = None

    def _get(self, url: str, params: dict[str, Any] | None = None, allow_404: bool = False) -> Any:
        try:
            resp = self.client.get(url, params=params)
            if allow_404 and resp.status_code == 404:
                return None
            resp.raise_for_status()
            return resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise BackendError(f"Jaeger {url} failed: {exc}") from exc

    def detect(self) -> tuple[str, str]:
        if self.api is None:
            tried = []
            for prefix, flavor in self.CANDIDATES:
                url = f"{self.base_url}{prefix}/services"
                try:
                    body = self._get(url)
                except BackendError as exc:
                    tried.append(f"{prefix}: {exc}"[:120])
                    continue
                if isinstance(body, dict) and ("services" in body or "data" in body):
                    self.api = (prefix, flavor)
                    break
                tried.append(f"{prefix}: unexpected body")
            else:
                raise BackendError("no Jaeger query API found; tried " + "; ".join(tried))
        return self.api

    def services(self) -> list[str]:
        prefix, flavor = self.detect()
        body = self._get(f"{self.base_url}{prefix}/services")
        names = body.get("services") if flavor == "v3" else body.get("data")
        return sorted(s for s in (names or []) if s != "jaeger")

    def _v3(self, prefix: str, service: str, start: datetime, end: datetime, n: int) -> list[Row]:
        params = {"query.service_name": service,
                  "query.start_time_min": start.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                  "query.start_time_max": end.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                  "query.num_traces": n, "query.search_depth": n}
        body = self._get(f"{self.base_url}{prefix}/traces", params, allow_404=True)
        return flatten_otlp(body, self.ok_rate) if body else []

    def _legacy(self, prefix: str, service: str, start: datetime, end: datetime, n: int,
                tags: dict[str, str] | None = None) -> list[Row]:
        params: dict[str, Any] = {"service": service, "start": int(_ts(start) * 1e6),
                                  "end": int(_ts(end) * 1e6), "limit": n}
        if tags:
            params["tags"] = json.dumps(tags)
        body = self._get(f"{self.base_url}{prefix}/traces", params, allow_404=True)
        return flatten_jaeger((body or {}).get("data") or [], self.ok_rate)

    def export(self, start: datetime, end: datetime) -> list[Row]:
        prefix, flavor = self.detect()
        seen: dict[str, Row] = {}
        started, services = self.clock(), self.services()
        self.skipped = []
        for n, service in enumerate(services):
            if self.clock() - started > self.budget_s:
                self.skipped = services[n:]
                break
            if flavor == "v3":  # no portable error filter in v3: ask for more traces, keep errors locally
                batches = [self._v3(prefix, service, start, end, self.limit_all + self.limit_error)]
            else:
                batches = [self._legacy(prefix, service, start, end, self.limit_error, {"error": "true"}),
                           self._legacy(prefix, service, start, end, self.limit_all)]
            for batch in batches:
                for row in batch:
                    seen.setdefault(row["span_id"], row)
        return sorted(seen.values(), key=lambda r: r["start_us"])


def topology(spans: list[Row]) -> dict[str, Any]:
    """Service call graph from parent/child spans that cross a service boundary."""
    by_id = {r["span_id"]: r for r in spans}
    edges: dict[tuple[str, str], dict[str, int]] = {}
    for r in spans:
        parent = by_id.get(r["parent_span_id"] or "")
        if parent and parent["service"] != r["service"]:
            e = edges.setdefault((parent["service"], r["service"]), {"calls": 0, "errors": 0})
            e["calls"] += 1
            e["errors"] += int(r["error"])
    services = sorted({r["service"] for r in spans})
    return {"services": services,
            "edges": [{"from": a, "to": b, **v} for (a, b), v in sorted(edges.items())],
            "source": "sampled spans (all errors, all spans of 1 s or more, 10 % of the rest)"}


# --------------------------------------------------------------------------- Kubernetes

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
# Severity, most specific format first. A bare word only counts in capitals near the start of the line, so
# text like "'service.criticality': 'critical'" in a multi-line object dump is not read as a severity.
_SEVERITY = re.compile(r"\b(FATAL|CRITICAL|ERROR|ERR|WARN(?:ING)?|INFO|DEBUG|TRACE)\b")
_PINO = re.compile(r'"level"\s*:\s*(\d{2})\b')                       # Node (pino) JSON: 30 info, 50 error
_PINO_SEV = {10: "TRACE", 20: "DEBUG", 30: "INFO", 40: "WARN", 50: "ERROR", 60: "FATAL"}
_KEYED = re.compile(r"(?:\"level\"|\"severity\"|\blevel=|severityText:)\s*:?\s*[\"']?([A-Za-z]+)")
_BRACKET = re.compile(r"\[(trace|debug|info|warn|warning|error|critical)\]")  # envoy: [info][main]
_HTTP_STATUS = re.compile(r'HTTP/[\d.]+"\s(\d{3})\b')                  # access logs: 5xx error, 4xx warn
_KNOWN = {"FATAL", "CRITICAL", "ERROR", "ERR", "WARN", "WARNING", "INFO", "DEBUG", "TRACE"}
_DOTNET = re.compile(r"^\s*(fail|warn|info|crit|dbug|trce):")  # Microsoft.Extensions.Logging console format
_DOTNET_SEV = {"fail": "ERROR", "warn": "WARN", "info": "INFO", "crit": "FATAL", "dbug": "DEBUG", "trce": "TRACE"}
_TRACE_ID = re.compile(r"trace[_-]?id[\"'=: ]+([0-9a-f]{32})", re.I)
_SEV_NORMAL = {"ERR": "ERROR", "WARNING": "WARN", "CRITICAL": "FATAL"}


def _severity(msg: str) -> str:
    if m := _DOTNET.match(msg):
        return _DOTNET_SEV[m.group(1)]
    if m := _PINO.search(msg):
        return _PINO_SEV.get(int(m.group(1)), "")
    if m := _KEYED.search(msg):
        word = m.group(1).upper()
        return word if word in _KNOWN else ""
    if m := _BRACKET.search(msg[:80]):
        return m.group(1).upper()
    if m := _HTTP_STATUS.search(msg):
        code = int(m.group(1))
        return "ERROR" if code >= 500 else "WARN" if code >= 400 else "INFO"
    if m := _SEVERITY.search(msg[:80]):
        return m.group(1)
    return ""


def parse_log_line(pod: str, container: str, line: str) -> Row | None:
    stamp, _, msg = line.partition(" ")
    msg = _ANSI.sub("", msg)  # some services log with terminal colours
    try:
        ts = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    severity = _severity(msg)
    tid = _TRACE_ID.search(msg)
    return {"ts": ts.timestamp(), "pod": pod, "container": container,
            "service": pod.rsplit("-", 2)[0] if pod.count("-") >= 2 else pod,
            "severity": _SEV_NORMAL.get(severity, severity), "trace_id": tid.group(1) if tid else None,
            "message": msg[:4000]}


@dataclass
class K8sExporter:
    namespace: str
    context: str | None = None
    max_lines_per_container: int = 5000
    budget_s: float = 300.0  # for all of logs(); containers not reached in time are listed in skipped
    # flagd logs name the flag that changed: that is the answer key, so it is never exported.
    skip_pods: tuple[str, ...] = ("flagd", "load-generator", "opensearch", "jaeger", "prometheus", "grafana",
                                  "otel-collector")
    run: Any = field(default=subprocess.run)
    clock: Any = field(default=time.monotonic)
    skipped: list[str] = field(default_factory=list)

    def _kubectl(self, *args: str) -> str:
        cmd = ["kubectl", *(["--context", self.context] if self.context else []), "-n", self.namespace, *args]
        proc = self.run(cmd, capture_output=True, text=True, timeout=120)
        if proc.returncode != 0:
            raise BackendError(f"{' '.join(cmd)} failed: {proc.stderr.strip()[:300]}")
        return proc.stdout

    def pods(self) -> list[dict[str, Any]]:
        return json.loads(self._kubectl("get", "pods", "-o", "json"))["items"]

    def image_digests(self) -> dict[str, str]:
        out: dict[str, str] = {}
        for pod in self.pods():
            for cs in pod.get("status", {}).get("containerStatuses", []):
                out[cs["name"]] = cs.get("imageID") or cs.get("image", "")
        return dict(sorted(out.items()))

    def logs(self, start: datetime, end: datetime) -> list[Row]:
        rows: list[Row] = []
        since = start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        started, self.skipped = self.clock(), []
        for pod in self.pods():
            name = pod["metadata"]["name"]
            if name.startswith(self.skip_pods):
                continue
            for c in pod["spec"]["containers"]:
                if self.clock() - started > self.budget_s:
                    self.skipped.append(f"{name}/{c['name']}")
                    continue
                try:
                    text = self._kubectl("logs", name, "-c", c["name"], "--timestamps",
                                         f"--since-time={since}", f"--tail={self.max_lines_per_container}")
                except (BackendError, subprocess.TimeoutExpired):
                    continue
                for line in text.splitlines():
                    row = parse_log_line(name, c["name"], line)
                    if row and row["ts"] <= end.timestamp():
                        rows.append(row)
        return sorted(rows, key=lambda r: r["ts"])

    def events(self, start: datetime, end: datetime) -> list[Row]:
        rows: list[Row] = []
        for ev in json.loads(self._kubectl("get", "events", "-o", "json"))["items"]:
            stamp = ev.get("lastTimestamp") or ev.get("eventTime") or ev.get("metadata", {}).get("creationTimestamp")
            if not stamp:
                continue
            ts = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if start <= ts <= end:
                obj = ev.get("involvedObject", {})
                rows.append({"ts": ts.timestamp(), "type": ev.get("type"), "reason": ev.get("reason"),
                             "object": f"{obj.get('kind')}/{obj.get('name')}", "message": ev.get("message"),
                             "count": ev.get("count", 1)})
        return sorted(rows, key=lambda r: r["ts"])
