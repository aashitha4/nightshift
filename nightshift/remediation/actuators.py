"""The hands: how an approved action reaches a cluster.

Each action is planned first (which change, how many replicas), and the plan is journaled before anything is
written. apply() is safe to repeat with the same key, and applied() can tell from the cluster itself whether a
write whose result was never recorded did land.
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol

from ..chaos.backends import BackendError
from .journal import Journal

ANNOTATION = "nightshift.dev/action"


class NothingToDoError(RuntimeError):
    """The action has no target: for example, no recorded change to roll back for that service."""


class Actuator(Protocol):
    def exists(self, service: str) -> bool: ...
    def replicas(self, service: str) -> int | None: ...
    def plan(self, action: str, service: str) -> dict[str, Any]: ...
    def applied(self, action: str, service: str, key: str, params: dict[str, Any]) -> bool: ...
    def apply(self, action: str, service: str, key: str, params: dict[str, Any]) -> dict[str, Any]: ...


class KubectlActuator:
    """Deployments through kubectl; configuration rollbacks through the change journal.

    A restart is a patch that stamps the pod template with the action's key. Kubernetes sees no difference when
    the same patch arrives twice, so a repeat can't cause a second rollout (`kubectl rollout restart` would).
    A scale sets an absolute, pre-planned replica count for the same reason.
    """

    def __init__(self, tenant: str, namespace: str, journal: Journal, *, rollback: Callable[[dict[str, Any]], None],
                 still_active: Callable[[dict[str, Any]], bool], context: str | None = None,
                 kubectl: str = "kubectl", timeout_s: int = 180, run: Any = subprocess.run):
        self.tenant, self.namespace, self.journal = tenant, namespace, journal
        self.rollback, self.still_active = rollback, still_active
        self.context, self.kubectl, self.timeout_s, self.run = context, kubectl, timeout_s, run

    def _kubectl(self, *args: str, missing_ok: bool = False) -> str:
        cmd = [self.kubectl, *(["--context", self.context] if self.context else []), "-n", self.namespace, *args]
        try:
            p = self.run(cmd, capture_output=True, text=True, check=False, timeout=self.timeout_s + 30)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise BackendError(f"kubectl {args[0]} failed: {e}") from e
        if p.returncode != 0:
            if missing_ok and "NotFound" in p.stderr:
                return ""
            raise BackendError(f"kubectl {' '.join(args[:3])} exited {p.returncode}: {p.stderr.strip()[:300]}")
        return p.stdout

    def _deployment(self, service: str) -> dict[str, Any] | None:
        out = self._kubectl("get", "deployment", service, "-o", "json", missing_ok=True)
        return json.loads(out) if out.strip() else None

    def exists(self, service: str) -> bool:
        return self._deployment(service) is not None

    def replicas(self, service: str) -> int | None:
        d = self._deployment(service)
        return int(d["spec"].get("replicas", 1)) if d else None

    def plan(self, action: str, service: str) -> dict[str, Any]:
        if action == "rollback_config_change":
            change = self.journal.latest_change(self.tenant, service)
            if change is None:
                raise NothingToDoError(f"no recorded configuration change to roll back for {service}")
            return {"change_id": change["change_id"]}
        if action == "scale_deployment":
            return {"replicas": (self.replicas(service) or 0) + 1}
        return {}

    def applied(self, action: str, service: str, key: str, params: dict[str, Any]) -> bool:
        if action == "rollback_config_change":
            change = self.journal.change(params["change_id"])
            if change is None:
                return False
            if change["rolled_back_at"] is not None:
                return True
            return not self.still_active(change["ref"]) and (not change["ref"].get("restart")
                                                             or self._stamped(service, key))
        if action == "scale_deployment":
            return self.replicas(service) == params["replicas"]
        return self._stamped(service, key)

    def _stamped(self, service: str, key: str) -> bool:
        d = self._deployment(service)
        meta = (d["spec"]["template"].get("metadata") or {}) if d else {}
        return (meta.get("annotations") or {}).get(ANNOTATION) == key

    def _restart(self, service: str, key: str) -> None:
        patch = {"spec": {"template": {"metadata": {"annotations": {ANNOTATION: key}}}}}
        self._kubectl("patch", "deployment", service, "--type=merge", "-p", json.dumps(patch))

    def apply(self, action: str, service: str, key: str, params: dict[str, Any]) -> dict[str, Any]:
        if action == "rollback_config_change":
            change = self.journal.change(params["change_id"])
            assert change is not None
            self.rollback(change["ref"])
            if change["ref"].get("restart"):          # the damage outlives the setting (a leaked heap, say)
                self._restart(service, key)
                self._rollout(service)
            self.journal.mark_rolled_back(params["change_id"])
            return {"rolled_back": params["change_id"]}
        if action == "scale_deployment":
            self._kubectl("scale", f"deployment/{service}", f"--replicas={params['replicas']}")
        else:
            self._restart(service, key)
        self._rollout(service)
        return {"service": service, **params}

    def _rollout(self, service: str) -> None:
        self._kubectl("rollout", "status", f"deployment/{service}", f"--timeout={self.timeout_s}s")


class SimCluster:
    """A cluster on paper for replayed incidents: it obeys every write it gets, twice if told twice, and keeps the
    list. That makes a duplicate write visible to the resilience suite."""

    def __init__(self, path: Path | str):
        self._db = sqlite3.connect(str(path), isolation_level=None, check_same_thread=False, timeout=30)
        self._db.execute("CREATE TABLE IF NOT EXISTS writes(key TEXT, action TEXT, service TEXT, at REAL)")

    def writes(self) -> list[dict[str, Any]]:
        rows = self._db.execute("SELECT key, action, service, at FROM writes ORDER BY rowid").fetchall()
        return [dict(zip(("key", "action", "service", "at"), r, strict=True)) for r in rows]

    def close(self) -> None:
        self._db.close()

    def exists(self, service: str) -> bool:
        return True

    def replicas(self, service: str) -> int | None:
        return 1

    def plan(self, action: str, service: str) -> dict[str, Any]:
        return {"replicas": 2} if action == "scale_deployment" else {}

    def applied(self, action: str, service: str, key: str, params: dict[str, Any]) -> bool:
        return any(w["key"] == key for w in self.writes())

    def apply(self, action: str, service: str, key: str, params: dict[str, Any]) -> dict[str, Any]:
        self._db.execute("INSERT INTO writes VALUES (?, ?, ?, ?)", (key, action, service, time.time()))
        return {"service": service, **params}
