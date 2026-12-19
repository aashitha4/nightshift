"""Where telemetry comes from: a recorded episode bundle (replay) or the running cluster (live).

Both sources hand the tools the same normalised rows (the bundle schemas in nightshift.bench.bundle), after
the same redaction and the same deterministic span sampling, so a tool call gives the same answer live and
in replay. Replay freezes "now" at the alert: rows after it are never loaded, so an agent can't peek at the
fault being reverted or the recovery (spec 6.3).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import pyarrow.parquet as pq

from ..bench.bundle import Redactor

Row = dict[str, Any]


class LabelAccessError(RuntimeError):
    """Raised when a replay is pointed at sealed labels instead of an agent-visible bundle."""


def parse_time(value: str | float | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, int | float):
        return datetime.fromtimestamp(float(value), UTC)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


class TelemetrySource(Protocol):
    def now(self) -> datetime: ...
    def alert(self) -> dict[str, Any] | None: ...
    def metrics(self, start: datetime, end: datetime) -> list[Row]: ...
    def spans(self, start: datetime, end: datetime) -> list[Row]: ...
    def logs(self, start: datetime, end: datetime) -> list[Row]: ...
    def events(self, start: datetime, end: datetime) -> list[Row]: ...


def _between(rows: list[Row], key: str, start: float, end: float, scale: float = 1.0) -> list[Row]:
    return [r for r in rows if start <= r[key] / scale <= end]


class BundleSource:
    """One recorded episode, frozen at its alert. Never reads labels/ (spec 7.2)."""

    FILES = ("meta.json", "alert.json", "metrics.parquet", "traces.parquet", "logs.parquet", "events.jsonl")

    def __init__(self, episode_dir: Path | str, freeze_at: datetime | None = None):
        d = Path(episode_dir).resolve()
        if "labels" in d.parts or not (d / "meta.json").exists():
            raise LabelAccessError(f"{d} is not an episode bundle (episodes/<id>/ with meta.json)")
        self.dir = d
        self.meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
        alert = json.loads((d / "alert.json").read_text(encoding="utf-8")) if (d / "alert.json").exists() else None
        self._alert = alert or None
        if freeze_at is None:
            if not self._alert:
                raise ValueError(f"{d.name} has no alert (status {self.meta.get('status')}); pass freeze_at")
            freeze_at = parse_time(self._alert["fired_at"])
        self._now = parse_time(freeze_at)
        cut = self._now.timestamp()
        # Loaded once and cut at "now": nothing after the freeze point exists for the tools.
        self._metrics = [r for r in self._read("metrics") if r["ts"] <= cut]
        self._spans = [r for r in self._read("traces") if r["start_us"] / 1e6 <= cut]
        self._logs = [r for r in self._read("logs") if r["ts"] <= cut]
        self._events = []
        if (d / "events.jsonl").exists():
            for line in (d / "events.jsonl").read_text(encoding="utf-8").splitlines():
                if line.strip():
                    e = json.loads(line)
                    if e["ts"] <= cut:
                        self._events.append(e)

    def _read(self, kind: str) -> list[Row]:
        path = self.dir / f"{kind}.parquet"
        return pq.read_table(path).to_pylist() if path.exists() else []

    def now(self) -> datetime:
        return self._now

    def alert(self) -> dict[str, Any] | None:
        return self._alert

    def metrics(self, start: datetime, end: datetime) -> list[Row]:
        return _between(self._metrics, "ts", start.timestamp(), end.timestamp())

    def spans(self, start: datetime, end: datetime) -> list[Row]:
        return _between(self._spans, "start_us", start.timestamp(), end.timestamp(), scale=1e6)

    def logs(self, start: datetime, end: datetime) -> list[Row]:
        return _between(self._logs, "ts", start.timestamp(), end.timestamp())

    def events(self, start: datetime, end: datetime) -> list[Row]:
        return _between(self._events, "ts", start.timestamp(), end.timestamp())


class LiveSource:
    """The running cluster, through the recorder's exporters and the same redactor as the bundles."""

    def __init__(self, *, prom: Any, jaeger: Any, k8s: Any, redactor: Redactor,
                 alert: dict[str, Any] | None = None, now: datetime | None = None):
        self.prom, self.jaeger, self.k8s, self.redactor = prom, jaeger, k8s, redactor
        self._alert = alert
        self._now = now

    def now(self) -> datetime:
        return self._now or datetime.now(UTC)

    def alert(self) -> dict[str, Any] | None:
        return self._alert

    def _clamp(self, end: datetime) -> datetime:
        return min(end, self.now())

    def metrics(self, start: datetime, end: datetime) -> list[Row]:
        rows, _, _ = self.prom.export(start, self._clamp(end))
        return self.redactor.metrics(rows)

    def spans(self, start: datetime, end: datetime) -> list[Row]:
        return self.redactor.spans(self.jaeger.export(start, self._clamp(end)))

    def logs(self, start: datetime, end: datetime) -> list[Row]:
        return self.redactor.logs(self.k8s.logs(start, self._clamp(end)))

    def events(self, start: datetime, end: datetime) -> list[Row]:
        end = self._clamp(end)
        return [{**e, "message": self.redactor.text(e.get("message"))} for e in self.k8s.events(start, end)
                if start.timestamp() <= e["ts"] <= end.timestamp()]
