"""In-memory fakes for flagd, the flag file, Prometheus and the clock."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from nightshift.chaos.catalog import Catalog
from nightshift.chaos.flags import active_faults, injected_variant
from nightshift.chaos.groundtruth import GroundTruthLog
from nightshift.chaos.health import HealthReport, ServiceHealth
from nightshift.chaos.orchestrator import Orchestrator, Settings

FIXTURE = Path(__file__).parent / "fixtures" / "demo.flagd.3.2.0.json"


@pytest.fixture
def demo_config() -> dict[str, Any]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


@pytest.fixture
def catalog() -> Catalog:
    return Catalog.load()


class MemoryFlagStore:
    def __init__(self, config: dict[str, Any]):
        self.config = copy.deepcopy(config)
        self.writes = 0
        self.history: list[dict[str, Any]] = []   # every config ever written, in order

    def read(self) -> dict[str, Any]:
        return copy.deepcopy(self.config)

    def write(self, config: dict[str, Any]) -> None:
        self.config = copy.deepcopy(config)
        self.history.append(copy.deepcopy(config))
        self.writes += 1

    def describe(self) -> str:
        return "memory"


class FakeFlagd:
    """Serves whatever is in the store, after `lag` stale answers. `broken` never picks up changes."""

    def __init__(self, store: MemoryFlagStore, catalog: Catalog, lag: int = 0, broken: bool = False):
        self.store, self.catalog, self.lag, self.broken = store, catalog, lag, broken
        self._served = copy.deepcopy(store.config)
        self._stale_left = 0
        self._seen_writes = store.writes
        self.calls = 0

    def evaluate(self, flag: str, context: dict[str, Any]) -> str:
        self.calls += 1
        if self.store.writes != self._seen_writes:
            self._seen_writes, self._stale_left = self.store.writes, self.lag
        if not self.broken:
            if self._stale_left > 0:
                self._stale_left -= 1
            else:
                self._served = copy.deepcopy(self.store.config)
        return injected_variant(self._served, self.catalog.get(flag))


class FakeHealth:
    """Unhealthy while any fault is active, and for `recovery_checks` checks after a fault was seen.

    "Seen" means any config written since the previous check had an active fault, so a fault that was
    injected and reverted between two checks (the hold) still leaves the shop needing to recover.
    """

    def __init__(self, store: MemoryFlagStore, catalog: Catalog, recovery_checks: int = 1,
                 start_unhealthy: bool = False):
        self.store, self.catalog = store, catalog
        self.recovery_checks = recovery_checks
        self._pending = recovery_checks if start_unhealthy else 0
        self._history_seen = 0
        self.calls = 0

    def check(self) -> HealthReport:
        self.calls += 1
        new_writes = self.store.history[self._history_seen:]
        self._history_seen = len(self.store.history)
        if any(active_faults(cfg, self.catalog) for cfg in new_writes):
            self._pending = self.recovery_checks
        active = bool(active_faults(self.store.config, self.catalog))
        unhealthy = active or self._pending > 0
        if not active and self._pending > 0:
            self._pending -= 1
        problems = ["error ratio 0.300 > 0.02"] if unhealthy else []
        report = [ServiceHealth("checkout", 0.3 if unhealthy else 0.001, 120.0, problems)]
        for flag in active_faults(self.store.config, self.catalog):  # the fault's own service breaks too
            svc = self.catalog.get(flag).root_cause_service
            if svc != "checkout":
                report.append(ServiceHealth(svc, 0.3, 120.0, ["error ratio 0.300 > 0.02"]))
        return HealthReport(report)


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.slept: list[float] = []

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.now += s

    def monotonic(self) -> float:
        return self.now


class RecordingRestarter:
    def __init__(self):
        self.restarted: list[str] = []

    def restart(self, service: str) -> None:
        self.restarted.append(service)


@pytest.fixture
def rig(demo_config, catalog, tmp_path):
    """A wired orchestrator with fakes. Override pieces through rig.make(...)."""

    class Rig:
        def __init__(self):
            self.store = MemoryFlagStore(demo_config)
            self.clock = FakeClock()
            self.labels = GroundTruthLog(tmp_path / "labels.jsonl")
            self.restarter = RecordingRestarter()
            self.logs: list[str] = []
            self.flagd = FakeFlagd(self.store, catalog)
            self.health = FakeHealth(self.store, catalog)

        def make(self, **settings: Any) -> Orchestrator:
            s = Settings(recovery_timeout_s=settings.pop("recovery_timeout_s", 120.0),
                         verify_timeout_s=settings.pop("verify_timeout_s", 10.0), **settings)
            return Orchestrator(self.store, catalog, self.labels, verifier=self.flagd, health=self.health,
                                restarter=self.restarter, settings=s, log=self.logs.append,
                                sleep=self.clock.sleep, monotonic=self.clock.monotonic)

    return Rig()
