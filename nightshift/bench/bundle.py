"""Write one episode as a bundle (agent-visible) plus a sealed label (never shipped with the bundle).

episodes/<id>/  meta.json alert.json metrics.parquet traces.parquet logs.parquet events.jsonl topology.json
labels/<id>.json
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

Row = dict[str, Any]

SCHEMAS = {
    "metrics": pa.schema([("ts", pa.float64()), ("query", pa.string()), ("labels", pa.string()),
                          ("value", pa.float64())]),
    "traces": pa.schema([("trace_id", pa.string()), ("span_id", pa.string()), ("parent_span_id", pa.string()),
                         ("service", pa.string()), ("name", pa.string()), ("kind", pa.string()),
                         ("start_us", pa.int64()), ("duration_us", pa.int64()), ("error", pa.bool_()),
                         ("status_message", pa.string()), ("attributes", pa.string())]),
    "logs": pa.schema([("ts", pa.float64()), ("pod", pa.string()), ("container", pa.string()),
                       ("service", pa.string()), ("severity", pa.string()), ("trace_id", pa.string()),
                       ("message", pa.string())]),
}

# Services whose telemetry describes the fault injection itself rather than its effect.
HIDDEN_SERVICES = {"flagd", "flagd-ui"}
# Any text containing one of these points at the injection mechanism (flag provider, flag evaluations).
# The same for Chaos Mesh, the other injector.
_HIDDEN_TEXT = re.compile(r"flagd|feature_flag|openfeature|ofrep|chaos-mesh|chaos-daemon|chaosmesh|networkchaos|"
                          r"stresschaos|podchaos|nightshift-chaos", re.I)


def change_id(episode_id: str) -> str:
    """The opaque id of an episode's configuration change: a hash, so it can't be mapped back to a fault."""
    return "cfg-" + hashlib.sha1(f"nightshift:{episode_id}".encode()).hexdigest()[:8]


def mentions_injection(s: Any) -> bool:
    return bool(s) and bool(_HIDDEN_TEXT.search(str(s)))


class Redactor:
    """Leakage guard: removes feature-flag identities from everything the agent can read."""

    def __init__(self, flag_names: Iterable[str]):
        names = sorted(set(flag_names), key=len, reverse=True)
        self.pattern = re.compile("|".join(re.escape(n) for n in names), re.I) if names else None

    def text(self, s: str | None) -> str | None:
        if s is None or self.pattern is None:
            return s
        return self.pattern.sub("<flag>", s)

    def spans(self, rows: list[Row]) -> list[Row]:
        out = []
        for r in rows:
            attrs = json.loads(r["attributes"])
            # flag evaluations and calls to the flag provider: drop the span (its rate changes on injection)
            if (r["service"] in HIDDEN_SERVICES or mentions_injection(r["name"])
                    or any(mentions_injection(v) for v in attrs.values())):
                continue
            # attributes recording a flag's value (e.g. demo.feature_flag.recommendation_cache): drop the key
            attrs = {k: v for k, v in attrs.items() if not mentions_injection(k)}
            out.append({**r, "name": self.text(r["name"]), "status_message": self.text(r["status_message"]),
                        "attributes": self.text(json.dumps(attrs, sort_keys=True, default=str))})
        return out

    def logs(self, rows: list[Row]) -> list[Row]:
        # lines about flag evaluations or the flag provider are dropped whole: even redacted, they point at
        # the injection (e.g. a provider reconnecting right after a flag change)
        return [{**r, "message": self.text(r["message"])} for r in rows
                if r["service"] not in HIDDEN_SERVICES and not mentions_injection(r["message"])]

    def metrics(self, rows: list[Row]) -> list[Row]:
        # series about the flag provider (its spans, its pod's CPU and memory) are dropped
        return [r for r in rows if not mentions_injection(r["labels"])]

    def events(self, rows: list[Row]) -> list[Row]:
        # Chaos Mesh writes events on objects named after the pod it is breaking (PodNetworkChaos/<pod>)
        return [{**r, "message": self.text(r.get("message"))} for r in rows
                if not any(mentions_injection(r.get(k)) for k in ("object", "reason", "message", "source"))]

    def meta(self, meta: dict[str, Any]) -> dict[str, Any]:
        out = dict(meta)
        for key in ("image_digests", "pods"):
            if isinstance(out.get(key), dict):
                out[key] = {k: v for k, v in out[key].items() if not (mentions_injection(k) or mentions_injection(v))}
        return out


def _write_parquet(path: Path, kind: str, rows: list[Row]) -> None:
    schema = SCHEMAS[kind]
    cols = {f.name: [r.get(f.name) for r in rows] for f in schema}
    pq.write_table(pa.table(cols, schema=schema), path, compression="zstd")


def _write_json(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_bundle(root: Path, episode_id: str, *, meta: dict[str, Any], alert: dict[str, Any] | None,
                 metrics: list[Row], spans: list[Row], logs: list[Row], events: list[Row],
                 topology: dict[str, Any] | None, label: dict[str, Any], redactor: Redactor) -> dict[str, Any]:
    """Write the bundle and its sealed label. Returns a manifest entry (files, sizes, checksums)."""
    ep = root / "episodes" / episode_id
    ep.mkdir(parents=True, exist_ok=True)
    spans, logs, metrics = redactor.spans(spans), redactor.logs(logs), redactor.metrics(metrics)
    events = redactor.events(events)
    meta = redactor.meta(meta)
    if topology is None:  # built from the redacted spans, so hidden services never appear as graph nodes
        from .exporters import topology as build_topology
        topology = build_topology(spans)
    _write_parquet(ep / "metrics.parquet", "metrics", metrics)
    _write_parquet(ep / "traces.parquet", "traces", spans)
    _write_parquet(ep / "logs.parquet", "logs", logs)
    with (ep / "events.jsonl").open("w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, sort_keys=True) + "\n")
    _write_json(ep / "topology.json", topology)
    _write_json(ep / "alert.json", alert)
    meta = {**meta, "counts": {"metric_points": len(metrics), "spans": len(spans), "log_lines": len(logs),
                               "events": len(events)}}
    _write_json(ep / "meta.json", meta)

    labels_dir = root / "labels"
    labels_dir.mkdir(parents=True, exist_ok=True)
    _write_json(labels_dir / f"{episode_id}.json", label)

    files = {p.name: {"bytes": p.stat().st_size, "sha256": sha256(p)} for p in sorted(ep.iterdir())}
    return {"episode_id": episode_id, "status": meta.get("status"), "files": files,
            "bytes": sum(f["bytes"] for f in files.values())}
