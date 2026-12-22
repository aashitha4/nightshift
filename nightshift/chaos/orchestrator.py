"""Chaos orchestrator v0: inject one fault, hold it, revert it, prove the shop is clean again.

Rules it enforces (each one is tested):
  * refuses to start an episode unless no fault is active and the baseline SLOs are green
  * a write only counts once flagd itself reports the new variant (OFREP), not when the file changed; a Chaos
    Mesh experiment only counts once Chaos Mesh reports it injected into every selected pod
  * revert always runs, even on Ctrl-C or an exception during the hold
  * an episode is only "completed" when the shop is healthy again; otherwise the cycle stops,
    because every later recording would be contaminated
  * injecting a fault that is already active at that variant is a no-op (idempotent)
  * every episode, including failed ones, is written to the ground-truth log
  * at the end of each hold the shop's health is recorded; an episode with no visible impact ends as
    "no_effect" (safe, but not a usable bench sample) and the cycle retries it
  * a container that restarts during the hold (a crash loop, an OOM kill) counts as impact, because the
    span-metric SLOs can lag a crash by minutes
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from .backends import BackendError, ChaosInjector, FlagStore, FlagVerifier, PodWatcher, Restarter
from .catalog import OFF_VARIANT, Catalog, Fault
from .flags import active_faults, all_off, config_hash, injected_variant, set_variant
from .groundtruth import GroundTruthLog, GroundTruthRecord, utcnow
from .health import HealthChecker, HealthReport

SAFE_END = ("completed", "no_effect")


class OrchestratorError(RuntimeError):
    pass


class NotCleanError(OrchestratorError):
    pass


@dataclass
class Settings:
    env: str = "staging"
    verify_timeout_s: float = 30.0
    poll_interval_s: float = 2.0
    recovery_timeout_s: float = 600.0
    recovery_poll_s: float = 15.0
    allow_multi: bool = False
    no_effect_retries: int = 1         # extra attempts for an episode that ends no_effect
    hold_poll_s: float = 0.0           # >0: check health during the hold to time the first impact
    is_kubernetes: bool = True
    demo_version: str = "3.2.0"
    # >0: an episode that starts while the SLOs are red waits up to this long for them to clear instead of
    # being refused. The aftermath of the previous episode (a restart, a lagging 5m window) is not a reason to
    # stop a whole recording run. Active faults are still refused at once.
    settle_timeout_s: float = 0.0
    # Recovery needs this many clean health checks in a row, so one lucky check can't end an episode.
    recovery_clean_checks: int = 1
    # Pause after a restart before checking recovery: the restart's own errors reach the span-metric
    # window only after a scrape or two.
    restart_settle_s: float = 0.0


@dataclass
class CycleResult:
    records: list[GroundTruthRecord] = field(default_factory=list)
    stopped_early: bool = False
    reason: str = ""

    @property
    def ok(self) -> bool:
        """Every episode ended safely: reverted and recovered (no_effect included)."""
        return not self.stopped_early and all(r.status in SAFE_END for r in self.records)

    @property
    def usable(self) -> list[GroundTruthRecord]:
        return [r for r in self.records if r.status == "completed"]


Log = Callable[[str], None]


class Orchestrator:
    def __init__(
        self,
        store: FlagStore,
        catalog: Catalog,
        labels: GroundTruthLog,
        verifier: FlagVerifier | None = None,
        health: HealthChecker | None = None,
        restarter: Restarter | None = None,
        settings: Settings | None = None,
        pods: PodWatcher | None = None,
        chaos: ChaosInjector | None = None,
        log: Log = print,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.store, self.catalog, self.labels = store, catalog, labels
        self.verifier, self.health, self.restarter, self.pods = verifier, health, restarter, pods
        self.chaos = chaos
        self._restart_base: dict[str, dict[str, int]] = {}
        self.s = settings or Settings()
        self.log, self.sleep, self.monotonic = log, sleep, monotonic

    # ------------------------------------------------------------------ read-only

    def active(self) -> dict[str, str]:
        """Every injected fault: flags set away from off, and NightShift's Chaos Mesh experiments."""
        found = active_faults(self.store.read(), self.catalog)
        if self.chaos is not None:
            found |= self.chaos.active()
        return found

    def check_health(self) -> HealthReport | None:
        return self.health.check() if self.health else None

    def preflight(self, settle: bool = False) -> None:
        """Raise NotCleanError unless the shop is in a clean baseline. settle: wait up to settle_timeout_s
        for red SLOs to clear first."""
        active = self.active()
        if active:
            raise NotCleanError(f"faults already active: {active}. Run `nightshift chaos revert --all` first.")
        report = self.check_health()
        if report is not None and not report.ok and settle and self.s.settle_timeout_s > 0:
            deadline = self.monotonic() + self.s.settle_timeout_s
            while not report.ok and self.monotonic() < deadline:
                self.log(f"  … settling before the next episode: {'; '.join(report.problems)[:160]}")
                self.sleep(self.s.recovery_poll_s)
                report = self.check_health()
        if report is not None and not report.ok:
            raise NotCleanError("baseline SLOs not green: " + "; ".join(report.problems))

    # ------------------------------------------------------------------ container restarts

    def _watched(self, fault: Fault) -> list[str]:
        return sorted({fault.root_cause_service, *fault.affected_services})

    def _restart_counts(self, fault: Fault) -> dict[str, dict[str, int]] | None:
        if self.pods is None or not self.s.is_kubernetes:
            return None
        try:
            return {svc: {pod: n for pod, (n, _) in self.pods.restarts(svc).items()} for svc in self._watched(fault)}
        except Exception as exc:  # restarts are an extra signal; never fail an episode over them
            self.log(f"  ! restart count unavailable: {exc}")
            return None

    def restart_problems(self, fault: Fault, episode_id: str) -> dict[str, list[str]]:
        """Services whose containers restarted since the fault went in, as health-style problems."""
        base = self._restart_base.get(episode_id)
        if base is None or self.pods is None:
            return {}
        problems: dict[str, list[str]] = {}
        for svc in self._watched(fault):
            try:
                now = self.pods.restarts(svc)
            except Exception as exc:
                self.log(f"  ! restart count unavailable for {svc}: {exc}")
                continue
            before = base.get(svc, {})
            new = sum(max(0, n - before.get(pod, 0)) for pod, (n, _) in now.items())
            if new:
                reasons = sorted({r for _, r in now.values() if r})
                problems[svc] = [f"container restarted {new}x" + (f" ({', '.join(reasons)})" if reasons else "")]
        return problems

    # ------------------------------------------------------------------ writes

    def _wait_for_variant(self, fault: Fault, expected: str) -> None:
        if self.verifier is None:
            self.log(f"  ! no OFREP verifier configured: cannot confirm flagd serves {fault.flag}={expected}")
            return
        deadline = self.monotonic() + self.s.verify_timeout_s
        last: str | Exception | None = None
        while True:
            try:
                last = self.verifier.evaluate(fault.flag, fault.verify_context)
                if last == expected:
                    return
            except BackendError as exc:
                last = exc
            if self.monotonic() >= deadline:
                raise OrchestratorError(
                    f"flagd did not serve {fault.flag}={expected} within {self.s.verify_timeout_s:.0f}s "
                    f"(last seen: {last}). Is the flag file the one flagd watches?")
            self.sleep(self.s.poll_interval_s)

    def _wait_chaos(self, fault: Fault, present: bool) -> None:
        assert self.chaos is not None
        deadline = self.monotonic() + max(self.s.verify_timeout_s, 60.0)
        while True:
            try:
                ok = self.chaos.injected(fault) if present else not self.chaos.exists(fault)
            except BackendError as exc:
                ok, last = False, exc
            else:
                last = None
            if ok:
                return
            if self.monotonic() >= deadline:
                what = "report it injected" if present else "remove it"
                raise OrchestratorError(f"Chaos Mesh did not {what} for {fault.flag} in time"
                                        + (f" ({last})" if last else ""))
            self.sleep(self.s.poll_interval_s)

    def _inject_chaos(self, fault: Fault, variant: str) -> tuple[str, str]:
        if self.chaos is None:
            raise OrchestratorError(f"{fault.flag} is a Chaos Mesh fault, but no Chaos Mesh backend is configured")
        before = config_hash({"active": self.active()})
        current = self.active()
        if current.get(fault.flag) == variant:
            self.log(f"  = {fault.flag} already at {variant} (no-op)")
            self._wait_chaos(fault, True)
            return before, before
        others = {k: v for k, v in current.items() if k != fault.flag}
        if others and not self.s.allow_multi:
            raise OrchestratorError(f"other faults active {others}; pass allow_multi for multi-fault episodes")
        manifest = self.chaos.apply(fault, variant)
        self._wait_chaos(fault, True)
        return before, config_hash(manifest)

    def inject(self, fault: Fault, variant: str) -> tuple[str, str]:
        """Set the fault and wait until flagd (or Chaos Mesh) serves it. Returns (hash_before, hash_after)."""
        if not fault.usable:
            raise OrchestratorError(f"{fault.flag} is not usable as a fault: {fault.notes}")
        if fault.k8s_only and not self.s.is_kubernetes:
            raise OrchestratorError(f"{fault.flag} only works on Kubernetes")
        if fault.kind == "chaos":
            return self._inject_chaos(fault, variant)
        config = self.store.read()
        before = config_hash(config)
        if injected_variant(config, fault) == variant:
            self.log(f"  = {fault.flag} already at {variant} (no-op)")
            self._wait_for_variant(fault, variant)
            return before, before
        others = {k: v for k, v in self.active().items() if k != fault.flag}
        if others and not self.s.allow_multi:
            raise OrchestratorError(f"other faults active {others}; pass allow_multi for multi-fault episodes")
        new = set_variant(config, fault, variant)
        self.store.write(new)
        self._wait_for_variant(fault, variant)
        return before, config_hash(new)

    def revert(self, fault: Fault) -> str:
        if fault.kind == "chaos":
            if self.chaos is None:
                raise OrchestratorError(f"no Chaos Mesh backend to revert {fault.flag}")
            self.chaos.delete(fault)
            self._wait_chaos(fault, False)
            return config_hash({"active": self.active()})
        config = self.store.read()
        if injected_variant(config, fault) != OFF_VARIANT:
            config = set_variant(config, fault, OFF_VARIANT)
            self.store.write(config)
        self._wait_for_variant(fault, OFF_VARIANT)
        return config_hash(config)

    def revert_all(self) -> dict[str, str]:
        config = self.store.read()
        active = active_faults(config, self.catalog)
        if active:
            self.store.write(all_off(config, self.catalog))
        for flag in active:
            self._wait_for_variant(self.catalog.get(flag), OFF_VARIANT)
        if self.chaos is not None:
            for name, variant in self.chaos.active().items():
                if name in self.catalog:
                    self.revert(self.catalog.get(name))
                    active[name] = variant
        return active

    def wait_until_clean(self) -> HealthReport | None:
        if self.health is None:
            return None
        deadline = self.monotonic() + self.s.recovery_timeout_s
        need, clean = max(1, self.s.recovery_clean_checks), 0
        while True:
            report = self.health.check()
            clean = clean + 1 if report.ok else 0
            if clean >= need:
                return report
            if self.monotonic() >= deadline:
                raise NotCleanError("did not recover: " + ("; ".join(report.problems) if not report.ok else
                                                           f"only {clean} of {need} clean checks in a row"))
            if not report.ok:
                self.log(f"  … waiting for recovery: {'; '.join(report.problems)[:160]}")
            self.sleep(self.s.recovery_poll_s)

    # ------------------------------------------------------------------ episodes

    @contextmanager
    def episode(self, fault: Fault, variant: str, episode_id: str | None = None,
                before_inject: Callable[[GroundTruthRecord], None] | None = None,
                ) -> Iterator[GroundTruthRecord]:
        """One episode. before_inject runs after a clean preflight (e.g. to record a baseline); the shop
        must still be clean afterwards or the episode is refused."""
        rec = GroundTruthRecord(
            episode_id=episode_id or f"ep-{utcnow():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}",
            env=self.s.env, flag=fault.flag, variant=variant, mechanism=fault.mechanism,
            root_cause_service=fault.root_cause_service, affected_services=fault.affected_services,
            store=self.store.describe(), demo_version=self.s.demo_version,
        )
        raised = False
        try:
            self.preflight(settle=True)
            if before_inject is not None:
                before_inject(rec)
                self.preflight()
            self.log(f"▶ {rec.episode_id}: inject {fault.flag}={variant} ({fault.mechanism} in "
                     f"{fault.root_cause_service})")
            try:
                rec.config_hash_before, rec.config_hash_injected = self.inject(fault, variant)
            except Exception:
                rec.status = "inject_failed"
                raise
            rec.injected_at = rec.verified_at = utcnow()
            rec.status = "aborted"  # becomes "completed" only after a clean recovery
            counts = self._restart_counts(fault)
            if counts is not None:
                self._restart_base[rec.episode_id] = counts
            yield rec
        except BaseException as exc:
            raised = True
            rec.notes.append(f"{type(exc).__name__}: {exc}")
            raise
        finally:
            # inject_failed may still have written the file (e.g. flagd never confirmed), so revert too
            if rec.injected_at is not None or rec.status == "inject_failed":
                self._finish(fault, rec, aborted=raised or rec.status != "aborted")
            self._restart_base.pop(rec.episode_id, None)
            self.labels.append(rec)
            self.log(f"■ {rec.episode_id}: {rec.status}"
                     + (f", recovered in {rec.recovery_seconds:.0f}s" if rec.recovery_seconds else ""))

    def _finish(self, fault: Fault, rec: GroundTruthRecord, aborted: bool) -> None:
        """Revert, restart if needed, wait for recovery. aborted: the episode raised or never injected."""
        try:
            rec.config_hash_after = self.revert(fault)
            rec.reverted_at = utcnow()
            self.log(f"  ↺ reverted {fault.flag}")
        except Exception as exc:  # the one state we can't recover from automatically
            rec.status = "revert_failed"
            rec.notes.append(f"revert failed: {exc}")
            self.log(f"  ✗ REVERT FAILED for {fault.flag}: {exc}. Fix by hand before anything else.")
            return
        if fault.revert_requires_restart:
            if self.restarter is None:
                rec.notes.append(f"needs restart of {fault.root_cause_service}, but no restarter configured")
            else:
                self.log(f"  ⟳ restarting {fault.root_cause_service} (damage outlives the flag)")
                try:
                    self.restarter.restart(fault.root_cause_service)
                    rec.restarted_services.append(fault.root_cause_service)
                except Exception as exc:
                    rec.notes.append(f"restart failed: {exc}")
                if self.s.restart_settle_s > 0:
                    self.sleep(self.s.restart_settle_s)
        try:
            self.wait_until_clean()
            rec.recovered_at = utcnow()
            if not aborted:
                rec.status = "no_effect" if rec.impact_visible is False else "completed"
        except NotCleanError as exc:
            rec.status = "not_recovered"
            rec.notes.append(str(exc))

    def measure_impact(self, fault: Fault, rec: GroundTruthRecord) -> None:
        """Record which services breach their SLOs while the fault is still on. Never fails the episode."""
        if self.health is None:
            return
        try:
            report = self.health.check()
        except Exception as exc:  # a broken health check must not skip the revert
            rec.notes.append(f"impact check failed: {exc}")
            self.log(f"  ! impact check failed: {exc}")
            return
        rec.impact = {s.service: list(s.problems) for s in report.services if s.problems}
        for svc, problems in self.restart_problems(fault, rec.episode_id).items():
            rec.impact.setdefault(svc, []).extend(problems)
        expected = {fault.root_cause_service, *fault.affected_services}
        rec.impact_visible = bool(expected & rec.impact.keys())
        if rec.impact_visible:
            seen = "; ".join(f"{svc}: {', '.join(probs)}" for svc, probs in sorted(rec.impact.items()))
            self.log(f"  ⚡ impact: {seen[:160]}")
        else:
            seen = f" (only elsewhere: {', '.join(sorted(rec.impact))})" if rec.impact else ""
            self.log(f"  ! no visible impact on {', '.join(sorted(expected))}{seen}")

    def hold(self, fault: Fault, rec: GroundTruthRecord, hold_s: float) -> None:
        """Keep the fault on for hold_s, then measure its impact. With hold_poll_s set, health is also
        polled during the hold and the first SLO breach is timed (the recorder uses it as the alert)."""
        self.log(f"  ⏳ holding {hold_s:.0f}s")
        if self.s.hold_poll_s <= 0 or self.health is None:
            self.sleep(hold_s)
        else:
            end = self.monotonic() + hold_s
            while (left := end - self.monotonic()) > 0:
                self.sleep(min(self.s.hold_poll_s, left))
                if rec.first_impact_at is not None or self.monotonic() >= end:
                    continue
                try:
                    report = self.health.check()
                except Exception as exc:
                    self.log(f"  ! health poll failed: {exc}")
                    continue
                firing = {s.service: list(s.problems) for s in report.services if s.problems}
                for svc, problems in self.restart_problems(fault, rec.episode_id).items():
                    firing.setdefault(svc, []).extend(problems)
                if firing:
                    rec.first_impact_at = utcnow()
                    rec.first_impact = firing
                    shown = "; ".join(f"{s}: {p}" for s, ps in firing.items() for p in ps)
                    self.log(f"  ⚑ first impact after {hold_s - left + min(self.s.hold_poll_s, left):.0f}s: "
                             f"{shown[:120]}")
        self.measure_impact(fault, rec)

    def run_episode(self, fault: Fault, variant: str, hold_s: float) -> GroundTruthRecord:
        with self.episode(fault, variant) as rec:
            self.hold(fault, rec, hold_s)
        return rec

    def cycle(self, specs: list[tuple[Fault, str]], hold_s: float) -> CycleResult:
        """Run episodes back to back. Stops at the first episode that leaves the shop unclean."""
        result = CycleResult()
        for fault, variant in specs:
            for attempt in range(1 + max(0, self.s.no_effect_retries)):
                if attempt:
                    self.log(f"  ↻ retrying {fault.flag}={variant}: no visible impact last time "
                             f"(attempt {attempt + 1})")
                try:
                    rec = self.run_episode(fault, variant, hold_s)
                except OrchestratorError as exc:  # includes NotCleanError from preflight
                    result.stopped_early, result.reason = True, f"{fault.flag}: {exc}"
                    result.records.append(self.labels.read_all()[-1])  # episode() always logs its record
                    return result
                result.records.append(rec)
                if rec.status not in SAFE_END:
                    result.stopped_early, result.reason = True, f"{fault.flag} ended {rec.status}: {rec.notes}"
                    return result
                if rec.status == "completed":
                    break
        return result
