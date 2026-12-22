"""Record plan items as episode bundles.

Per item: wait until clean -> record a clean baseline -> inject -> hold (health polled to time the alert)
-> revert -> wait for recovery -> export the window -> write bundle + sealed label -> publish -> mark done.
Traces are exported per phase (baseline, hold, recovery) because Jaeger keeps only the newest traces.
"""

from __future__ import annotations

import _thread
import hashlib
import os
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ..chaos.catalog import Catalog
from ..chaos.groundtruth import GroundTruthRecord, utcnow
from ..chaos.orchestrator import SAFE_END, NotCleanError, Orchestrator, OrchestratorError
from .bundle import Redactor, write_bundle
from .exporters import JaegerExporter, K8sExporter, PrometheusExporter
from .plan import PlanItem
from .sink import LocalSink, Sink

# Order in which a pager would surface a breach: user-facing first.
ALERT_ORDER = ["frontend-proxy", "frontend", "checkout", "cart", "product-catalog", "recommendation", "ad",
               "shipping", "currency", "payment", "fraud-detection"]

Log = Callable[[str], None]


@dataclass
class RecorderSettings:
    wave: int
    baseline_s: float = 600.0
    recovery_margin_s: float = 60.0
    retries: int = 1
    deadline_s: float | None = None          # stop starting new episodes after this many seconds
    warmup_timeout_s: float = 1800.0
    warmup_clean_checks: int = 3
    warmup_poll_s: float = 60.0
    # Hard wall-clock limit per attempt: baseline + hold + this. Recovery waits and exports are bounded one by
    # one, but a slow backend can stack them up; past the limit the episode is reverted and the shard stops, so
    # the episodes already finished still get uploaded and the next run of the wave picks up the rest.
    episode_margin_s: float = 3000.0          # settle 900 + recovery 120-720 + exports ~900, with room
    extra_meta: dict[str, Any] = field(default_factory=dict)


def build_alert(rec: GroundTruthRecord) -> dict[str, Any] | None:
    firing = rec.first_impact or rec.impact
    fired_at = rec.first_impact_at or rec.reverted_at
    if not firing or fired_at is None:
        return None
    service = next((s for s in ALERT_ORDER if s in firing), sorted(firing)[0])
    return {"name": "SLOBreach", "fired_at": fired_at.isoformat(), "service": service,
            "signals": firing[service], "firing": {s: firing[s] for s in sorted(firing)},
            "summary": f"{service}: {'; '.join(firing[service])}"}


class EpisodeTimeout(BaseException):  # noqa: N818 - reads like KeyboardInterrupt, which it stands in for
    """One episode ran past its wall-clock limit. A BaseException, so the export guards (which catch
    Exception) can't swallow it; the orchestrator's revert still runs on the way out."""


@contextmanager
def watchdog(seconds: float | None) -> Iterator[None]:
    """Interrupt the main thread after `seconds`. On POSIX the signal also breaks a blocking system call."""
    if not seconds or threading.current_thread() is not threading.main_thread():
        yield
        return
    fired = threading.Event()

    def fire() -> None:
        fired.set()
        if hasattr(signal, "pthread_kill"):
            signal.pthread_kill(threading.main_thread().ident, signal.SIGINT)
        else:
            _thread.interrupt_main()

    timer = threading.Timer(seconds, fire)
    timer.daemon = True
    timer.start()
    try:
        yield
    except KeyboardInterrupt:
        if fired.is_set():
            raise EpisodeTimeout(f"ran past its {seconds:.0f}s limit") from None
        raise
    finally:
        timer.cancel()


def recorder_commit() -> str:
    if os.environ.get("GITHUB_SHA"):
        return os.environ["GITHUB_SHA"]
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


class Recorder:
    def __init__(self, orch: Orchestrator, catalog: Catalog, out: Path, settings: RecorderSettings, *,
                 prom: PrometheusExporter | None, jaeger: JaegerExporter | None, k8s: K8sExporter | None,
                 sink: Sink | None = None, log: Log = print,
                 sleep: Callable[[float], None] = time.sleep, monotonic: Callable[[], float] = time.monotonic,
                 now: Callable[[], datetime] = utcnow):
        self.orch, self.catalog, self.out, self.s = orch, catalog, out, settings
        self.prom, self.jaeger, self.k8s = prom, jaeger, k8s
        self.sink = sink or LocalSink(out)
        self.log, self.sleep, self.monotonic, self.now = log, sleep, monotonic, now
        self.redactor = Redactor(f.flag for f in catalog)
        self.started = monotonic()

    # ------------------------------------------------------------------ helpers

    def _safe(self, errors: list[str], what: str, fn: Callable[[], Any], default: Any) -> Any:
        try:
            return fn()
        except Exception as exc:  # an export failure must never block the revert or the next episode
            errors.append(f"{what}: {type(exc).__name__}: {exc}"[:500])
            self.log(f"  ! export {what} failed: {exc}")
            return default

    def _note_skipped(self, errors: list[str], what: str, exporter: Any) -> None:
        skipped = getattr(exporter, "skipped", None)
        if skipped:
            errors.append(f"{what}: time budget used up, skipped {len(skipped)}: {', '.join(skipped)}"[:500])
            self.log(f"  ! {what}: time budget used up, skipped {len(skipped)}")

    def warm_up(self) -> bool:
        """Wait for a few clean health checks in a row before the first episode."""
        if self.orch.health is None:
            return True
        clean, deadline = 0, self.monotonic() + self.s.warmup_timeout_s
        while self.monotonic() < deadline:
            report = self.orch.health.check()
            clean = clean + 1 if report.ok else 0
            self.log(f"  warm-up: {'clean' if report.ok else 'not clean'} ({clean}/{self.s.warmup_clean_checks})"
                     + ("" if report.ok else f": {'; '.join(report.problems)[:120]}"))
            if clean >= self.s.warmup_clean_checks:
                return True
            self.sleep(self.s.warmup_poll_s)
        return False

    def _time_left(self) -> float | None:
        return None if self.s.deadline_s is None else self.s.deadline_s - (self.monotonic() - self.started)

    # ------------------------------------------------------------------ recording

    def record(self, items: list[PlanItem]) -> dict[str, Any]:
        done = self.sink.done(self.s.wave)
        todo = [i for i in items if i.episode_id not in done]
        self.log(f"wave {self.s.wave}: {len(items)} items in this shard, {len(items) - len(todo)} already done")
        summary: dict[str, Any] = {"recorded": [], "skipped_done": len(items) - len(todo), "left": [],
                                   "stopped": None}
        if todo and not self.warm_up():
            summary["stopped"] = "baseline never became clean"
            summary["left"] = [i.episode_id for i in todo]
            return summary
        if todo and self.jaeger is not None and hasattr(self.jaeger, "detect"):
            try:
                prefix, flavor = self.jaeger.detect()
                self.log(f"  traces: Jaeger {flavor} API at {self.jaeger.base_url}{prefix}")
            except Exception as exc:
                self.log(f"  ! traces unavailable, bundles will have no spans: {exc}")
        for n, item in enumerate(todo):
            left = self._time_left()
            need = self.s.baseline_s + item.hold_s + 1200  # + recovery and export
            if left is not None and left < need:
                summary["stopped"] = f"deadline: {left:.0f}s left, item needs ~{need:.0f}s"
                summary["left"] = [i.episode_id for i in todo[n:]]
                self.log(f"⏹ {summary['stopped']}; {len(summary['left'])} items go back to the queue")
                break
            try:
                try:
                    result = self.record_item(item)
                except NotCleanError as exc:
                    # A red SLO caught at the end of the baseline (one failed request on a low-traffic
                    # service is enough) spoils that baseline, not the shard: settle and record it again,
                    # once, if there is time. Nothing was injected and no bundle was written.
                    left = self._time_left()
                    if left is not None and left < need:
                        raise
                    self.log(f"  ↻ {item.episode_id}: {exc}; settling and recording the baseline again")
                    result = self.record_item(item)
            except (OrchestratorError, EpisodeTimeout) as exc:
                summary["stopped"] = f"{item.episode_id}: {exc}"
                summary["left"] = [i.episode_id for i in todo[n:]]
                self.log(f"✗ stopping: {item.episode_id} {exc}")
                break
            summary["recorded"].append(result)
            if result["final_status"] not in SAFE_END:
                summary["stopped"] = f"{item.episode_id} ended {result['final_status']}"
                summary["left"] = [i.episode_id for i in todo[n + 1:]]
                break
        return summary

    def episode_limit(self, item: PlanItem) -> float | None:
        return self.s.baseline_s + item.hold_s + self.s.episode_margin_s

    def record_item(self, item: PlanItem) -> dict[str, Any]:
        attempts = []
        for attempt in range(1 + max(0, self.s.retries)):
            episode_id = item.episode_id if attempt == 0 else f"{item.episode_id}-r{attempt}"
            if attempt:
                self.log(f"  ↻ {item.episode_id}: no visible impact, retrying as {episode_id}")
            with watchdog(self.episode_limit(item)):
                rec, entry = self.record_episode(item, episode_id)
            attempts.append({"episode_id": episode_id, "status": rec.status, "bytes": entry["bytes"]})
            if rec.status != "no_effect":
                break
        final = attempts[-1]["status"]
        if final in SAFE_END:  # finished for good; anything else is retried by the next run of the wave
            self.sink.mark(self.out, self.s.wave, item.episode_id,
                           {"item": item.as_dict(), "final_status": final, "attempts": attempts})
        return {"item": item.episode_id, "final_status": final, "attempts": attempts}

    def record_episode(self, item: PlanItem, episode_id: str) -> tuple[GroundTruthRecord, dict[str, Any]]:
        fault = self.catalog.get(item.flag)
        errors: list[str] = []
        spans: list[dict[str, Any]] = []

        def traces(phase: str, t0: datetime, t1: datetime) -> None:
            if self.jaeger:
                spans.extend(self._safe(errors, f"traces/{phase}", lambda: self.jaeger.export(t0, t1), []))
                self._note_skipped(errors, f"traces/{phase}", self.jaeger)

        def baseline(rec: GroundTruthRecord) -> None:
            rec.baseline_started_at = self.now()
            self.log(f"  ◌ {episode_id}: recording {self.s.baseline_s:.0f}s of clean baseline")
            self.sleep(self.s.baseline_s)
            traces("baseline", rec.baseline_started_at, self.now())

        with self.orch.episode(fault, item.variant, episode_id=episode_id, before_inject=baseline) as rec:
            self.orch.hold(fault, rec, item.hold_s)
            hold_end = self.now()
            traces("hold", rec.injected_at, hold_end)
        end = (rec.recovered_at or self.now()) + timedelta(seconds=self.s.recovery_margin_s)
        if rec.status in SAFE_END:
            self.sleep(self.s.recovery_margin_s)
        start = rec.baseline_started_at or rec.started_at
        traces("recovery", hold_end, end)
        seen: set[str] = set()
        spans = [s for s in spans if not (s["span_id"] in seen or seen.add(s["span_id"]))]

        metrics, series = ([], {})
        if self.prom:
            metrics, series, metric_errors = self._safe(errors, "metrics", lambda: self.prom.export(start, end),
                                                        ([], {}, []))
            errors.extend(metric_errors)
        logs = self._safe(errors, "logs", lambda: self.k8s.logs(start, end), []) if self.k8s else []
        self._note_skipped(errors, "logs", self.k8s)
        events = self._safe(errors, "events", lambda: self.k8s.events(start, end), []) if self.k8s else []
        digests = self._safe(errors, "image digests", self.k8s.image_digests, {}) if self.k8s else {}
        # Opaque change events: a change happened, not what it was. The ID is a hash of the
        # episode, so it can't be mapped back to a fault.
        change_id = "cfg-" + hashlib.sha1(f"nightshift:{episode_id}".encode()).hexdigest()[:8]
        for ts, what in ((rec.injected_at, "applied"), (rec.reverted_at, "rolled back")):
            if ts is not None:
                events.append({"ts": ts.timestamp(), "type": "Normal", "reason": "ConfigChange",
                               "object": f"config/{change_id}", "message": f"configuration change {change_id} {what}",
                               "count": 1})
        events.sort(key=lambda e: e["ts"])

        alert = build_alert(rec) if rec.status == "completed" else None
        meta = {
            "episode_id": episode_id, "plan_item": item.episode_id, "wave": self.s.wave, "status": rec.status,
            "env": rec.env, "demo_version": rec.demo_version, "chart_version": "0.43.1",
            "orchestrator_version": rec.orchestrator_version, "recorder_commit": recorder_commit(),
            "window": {"start": start.isoformat(), "end": end.isoformat()},
            "alert_at": alert["fired_at"] if alert else None,
            "metric_step_s": self.prom.spec.step_s if self.prom else None, "metric_series": series,
            "image_digests": digests, "export_errors": errors,
            "leakage_guards": ["fault identifiers redacted from logs, spans and events",
                               "telemetry of the fault-injection mechanism dropped (metrics, spans, logs, images)",
                               "labels stored separately (labels/), never inside the bundle"],
            **self.s.extra_meta,
        }
        label = {**rec.model_dump(mode="json"), "plan_item": item.as_dict(), "family": fault.mechanism,
                 "intensity": item.variant, "hold_s": item.hold_s,
                 "window": meta["window"], "alert": alert}
        entry = write_bundle(self.out, episode_id, meta=meta, alert=alert, metrics=metrics, spans=spans, logs=logs,
                             events=events, topology=None, label=label, redactor=self.redactor)
        self.log(f"  ▣ {episode_id}: bundle {entry['bytes'] / 1e6:.1f} MB ({len(metrics)} metric points, "
                 f"{len(spans)} spans, {len(logs)} log lines){' with export errors' if errors else ''}")
        self._safe(errors, "publish", lambda: self.sink.publish(self.out, episode_id), None)
        return rec, entry
