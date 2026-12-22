"""I/O adapters for the orchestrator: where the flag file lives, how flagd is checked, how Chaos Mesh experiments
are applied, how pods restart.

Each adapter has a small Protocol so the orchestrator can be tested with in-memory fakes.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any, Protocol

import httpx


class BackendError(RuntimeError):
    pass


# --------------------------------------------------------------------------- flag stores


class FlagStore(Protocol):
    def read(self) -> dict[str, Any]: ...
    def write(self, config: dict[str, Any]) -> None: ...
    def describe(self) -> str: ...


def _dump(config: dict[str, Any]) -> str:
    return json.dumps(config, indent=2, ensure_ascii=False) + "\n"


class FileFlagStore:
    """The flag file on local disk: Docker Compose mode (the demo bind-mounts src/flagd into flagd).

    The file is rewritten in place, not replaced, because flagd watches the file itself and some
    file watchers lose track of a file that is renamed over.
    """

    def __init__(self, path: Path):
        self.path = Path(path)

    def read(self) -> dict[str, Any]:
        return json.loads(self.path.read_text(encoding="utf-8"))

    def write(self, config: dict[str, Any]) -> None:
        with self.path.open("w", encoding="utf-8", newline="\n") as f:
            f.write(_dump(config))

    def describe(self) -> str:
        return f"file:{self.path}"


class KubectlFlagStore:
    """The flag file inside the flagd pod (Helm chart 0.43.x).

    The chart copies the ConfigMap into an emptyDir shared by the flagd container (/etc/flagd) and
    the flagd-ui sidecar (/app/data). flagd's image has no shell, so we read and write through the
    sidecar. Arguments are passed as a list (no shell on our side); the remote `sh -c` only ever
    sees the fixed path below, never user input.
    """

    def __init__(
        self,
        namespace: str,
        deployment: str = "flagd",
        container: str = "flagd-ui",
        path: str = "/app/data/demo.flagd.json",
        kubectl: str = "kubectl",
        context: str | None = None,
        timeout_s: float = 30.0,
    ):
        self.namespace, self.deployment, self.container, self.path = namespace, deployment, container, path
        self.kubectl, self.context, self.timeout_s = kubectl, context, timeout_s

    def _base(self) -> list[str]:
        cmd = [self.kubectl]
        if self.context:
            cmd += ["--context", self.context]
        return cmd + ["-n", self.namespace, "exec", "-i", f"deploy/{self.deployment}", "-c", self.container, "--"]

    def _run(self, args: list[str], stdin: str | None = None) -> str:
        try:
            proc = subprocess.run(
                self._base() + args, input=stdin, capture_output=True, text=True,
                timeout=self.timeout_s, check=False, encoding="utf-8",
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise BackendError(f"kubectl exec failed: {exc}") from exc
        if proc.returncode != 0:
            raise BackendError(f"kubectl exec exited {proc.returncode}: {proc.stderr.strip()}")
        return proc.stdout

    def read(self) -> dict[str, Any]:
        return json.loads(self._run(["cat", self.path]))

    def write(self, config: dict[str, Any]) -> None:
        self._run(["sh", "-c", f"cat > {self.path}"], stdin=_dump(config))

    def describe(self) -> str:
        return f"kubectl:{self.namespace}/deploy/{self.deployment}[{self.container}]:{self.path}"


# --------------------------------------------------------------------------- flagd verification


class FlagVerifier(Protocol):
    def evaluate(self, flag: str, context: dict[str, Any]) -> str: ...


class OfrepVerifier:
    """Ask flagd itself which variant it serves now (OFREP single-flag evaluation endpoint).

    Writing the file is not proof that flagd picked it up; this is.
    """

    def __init__(self, base_url: str, timeout_s: float = 5.0, client: httpx.Client | None = None):
        self.base_url = base_url.rstrip("/")
        self.client = client or httpx.Client(timeout=timeout_s)

    def evaluate(self, flag: str, context: dict[str, Any]) -> str:
        url = f"{self.base_url}/ofrep/v1/evaluate/flags/{flag}"
        body = {"context": {"targetingKey": "nightshift-orchestrator", **context}}
        try:
            resp = self.client.post(url, json=body)
        except httpx.HTTPError as exc:
            raise BackendError(f"OFREP request to {url} failed: {exc}") from exc
        if resp.status_code != 200:
            raise BackendError(f"OFREP {url} returned {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        variant = data.get("variant")
        if variant is None:
            raise BackendError(f"OFREP response for {flag} has no variant: {data}")
        return variant


# --------------------------------------------------------------------------- Chaos Mesh


class ChaosInjector(Protocol):
    def apply(self, fault: Any, variant: str) -> dict[str, Any]: ...
    def delete(self, fault: Any) -> None: ...
    def injected(self, fault: Any) -> bool: ...
    def exists(self, fault: Any) -> bool: ...
    def active(self) -> dict[str, str]: ...
    def describe(self) -> str: ...


CHAOS_KINDS = ("networkchaos", "stresschaos", "podchaos")


def chaos_name(fault_name: str) -> str:
    """A Kubernetes object name for a fault: netDelay@product-catalog -> nightshift-netdelay-product-catalog."""
    slug = "".join(c if c.isalnum() else "-" for c in fault_name.lower()).strip("-")
    return f"nightshift-{slug}"[:63]


class KubectlChaosMesh:
    """Chaos Mesh experiments through kubectl. They live in their own namespace (so their events never reach the
    target namespace, which the recorder exports) and select the target service's pods by label."""

    def __init__(self, target_namespace: str, namespace: str = "nightshift-chaos", kubectl: str = "kubectl",
                 context: str | None = None, timeout_s: int = 60):
        self.target_namespace, self.namespace = target_namespace, namespace
        self.kubectl, self.context, self.timeout_s = kubectl, context, timeout_s

    def _run(self, *args: str, stdin: str | None = None, ok_missing: bool = False) -> str:
        cmd = [self.kubectl] + (["--context", self.context] if self.context else []) + ["-n", self.namespace, *args]
        try:
            proc = subprocess.run(cmd, input=stdin, capture_output=True, text=True, check=False,
                                  timeout=self.timeout_s + 30, encoding="utf-8")
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise BackendError(f"kubectl {' '.join(args[:2])} failed: {exc}") from exc
        if proc.returncode != 0:
            if ok_missing and "NotFound" in proc.stderr:
                return ""
            raise BackendError(f"kubectl {' '.join(args[:3])} exited {proc.returncode}: {proc.stderr.strip()}")
        return proc.stdout

    def apply(self, fault: Any, variant: str) -> dict[str, Any]:
        manifest = fault.chaos_manifest(variant, chaos_name(fault.flag), self.namespace, self.target_namespace)
        self._run("apply", "-f", "-", stdin=json.dumps(manifest))
        return manifest

    def _get(self, fault: Any) -> dict[str, Any] | None:
        out = self._run("get", fault.chaos_kind.lower(), chaos_name(fault.flag), "-o", "json", ok_missing=True)
        return json.loads(out) if out.strip() else None

    def injected(self, fault: Any) -> bool:
        """True once Chaos Mesh reports the experiment injected into every selected pod."""
        obj = self._get(fault)
        conds = ((obj or {}).get("status") or {}).get("conditions") or []
        return any(c.get("type") == "AllInjected" and c.get("status") == "True" for c in conds)

    def exists(self, fault: Any) -> bool:
        return self._get(fault) is not None

    def delete(self, fault: Any) -> None:
        self._run("delete", fault.chaos_kind.lower(), chaos_name(fault.flag), "--ignore-not-found",
                  "--wait=true", f"--timeout={self.timeout_s}s")

    def active(self) -> dict[str, str]:
        try:
            out = self._run("get", ",".join(CHAOS_KINDS), "-l", "app.kubernetes.io/managed-by=nightshift",
                            "-o", "json")
        except BackendError as exc:
            if "resource type" in str(exc):   # Chaos Mesh not installed: no experiment can be running
                return {}
            raise
        found = {}
        for obj in json.loads(out or "{}").get("items", []):
            ann = obj["metadata"].get("annotations") or {}
            if "nightshift/fault" in ann:
                found[ann["nightshift/fault"]] = ann.get("nightshift/variant", "?")
        return found

    def describe(self) -> str:
        return f"chaos-mesh:{self.namespace}->{self.target_namespace}"


# --------------------------------------------------------------------------- restarts


class Restarter(Protocol):
    def restart(self, service: str) -> None: ...


class KubectlRestarter:
    """`kubectl rollout restart` and wait for the rollout, for faults whose damage outlives the flag."""

    def __init__(self, namespace: str, kubectl: str = "kubectl", context: str | None = None,
                 timeout_s: int = 300):
        self.namespace, self.kubectl, self.context, self.timeout_s = namespace, kubectl, context, timeout_s

    def _cmd(self, *args: str) -> list[str]:
        base = [self.kubectl] + (["--context", self.context] if self.context else [])
        return base + ["-n", self.namespace, *args]

    def restart(self, service: str) -> None:
        for args in (("rollout", "restart", f"deploy/{service}"),
                     ("rollout", "status", f"deploy/{service}", f"--timeout={self.timeout_s}s")):
            proc = subprocess.run(self._cmd(*args), capture_output=True, text=True, check=False,
                                  timeout=self.timeout_s + 30)
            if proc.returncode != 0:
                raise BackendError(f"{' '.join(args)} failed: {proc.stderr.strip()}")


# --------------------------------------------------------------------------- container restarts


class PodWatcher(Protocol):
    def restarts(self, service: str) -> dict[str, tuple[int, str]]:
        """pod name -> (container restarts, reason of the last termination or "")."""
        ...


class KubectlPodWatcher:
    """Container restart counts per service, from the demo chart's `opentelemetry.io/name` pod label."""

    def __init__(self, namespace: str, kubectl: str = "kubectl", context: str | None = None, timeout_s: int = 30):
        self.namespace, self.kubectl, self.context, self.timeout_s = namespace, kubectl, context, timeout_s

    def restarts(self, service: str) -> dict[str, tuple[int, str]]:
        cmd = [self.kubectl] + (["--context", self.context] if self.context else []) + [
            "-n", self.namespace, "get", "pods", "-l", f"opentelemetry.io/name={service}", "-o", "json"]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=self.timeout_s)
        if proc.returncode != 0:
            raise BackendError(f"get pods for {service} failed: {proc.stderr.strip()}")
        out: dict[str, tuple[int, str]] = {}
        for pod in json.loads(proc.stdout).get("items", []):
            n, reason = 0, ""
            for cs in pod.get("status", {}).get("containerStatuses") or []:
                n += int(cs.get("restartCount", 0))
                reason = ((cs.get("lastState") or {}).get("terminated") or {}).get("reason") or reason
            out[pod["metadata"]["name"]] = (n, reason)
        return out


class DockerRestarter:
    """Compose mode: the demo names each container after its service."""

    def restart(self, service: str) -> None:
        proc = subprocess.run(["docker", "restart", service], capture_output=True, text=True, check=False,
                              timeout=180)
        if proc.returncode != 0:
            raise BackendError(f"docker restart {service} failed: {proc.stderr.strip()}")
