"""Eval runner: every system investigates every alerting episode through obs-mcp, and every run is stored.

Runs are written to <out>/<system>/<episode>/trial-<k>.json and skipped when already there, so a killed job
resumes. The runner never reads labels; grading is a separate step over the stored runs.
"""

from __future__ import annotations

import json
import secrets
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ..agent.toolbox import LocalToolbox, RecordingToolbox, Toolbox
from ..agent.tracing import RunTracer
from ..evidence import Signer
from ..replay.tools import ObsTools
from .baselines import BASELINES
from .verdict import Verdict

AGENT_SYSTEMS = {"B2": "base model, full agent"}
SYSTEMS = {"B0": "most anomalous service", "B1": "PageRank RCA", **AGENT_SYSTEMS}


def episodes(bundles: Path) -> dict[str, ObsTools]:
    from ..obsmcp.server import replay_tenants
    return {t.removeprefix("replay:"): tools for t, tools in replay_tenants(bundles).items()}


def shard_of(items: list[str], shard: int, of: int) -> list[str]:
    return [x for i, x in enumerate(sorted(items)) if i % of == shard]


# ---------------------------------------------------------------- transports
class Transport:
    """Hands out a toolbox per episode, and the signer that can verify what it served."""
    signer: Signer

    def toolbox(self, episode: str) -> Toolbox: ...
    def release(self, box: Toolbox) -> None: ...
    def close(self) -> None: ...


class LocalTransport(Transport):
    def __init__(self, tenants: dict[str, ObsTools]):
        self.tenants, self.signer = tenants, Signer()

    def toolbox(self, episode: str) -> Toolbox:
        return LocalToolbox(self.tenants[episode], self.signer, f"replay:{episode}")

    def release(self, box: Toolbox) -> None:
        pass

    def close(self) -> None:
        pass


class McpTransport(Transport):
    """obs-mcp on a local port with its OAuth issuer; one token per episode, scoped to that tenant, read only."""

    def __init__(self, tenants: dict[str, ObsTools]):
        import httpx
        import uvicorn

        from ..obsmcp.server import ObsMCP, build_app
        from ..obsmcp.tokens import READ, Issuer, OAuthClient, TokenChecker, hash_secret

        self._httpx = httpx
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        self.base = f"http://127.0.0.1:{port}"
        self.secret = secrets.token_urlsafe(24)
        issuer = Issuer(f"{self.base}/oauth", [OAuthClient("eval-runner", hash_secret(self.secret), ["replay:*"],
                                                           [READ])])
        names = {f"replay:{e}": t for e, t in tenants.items()}
        self.signer = Signer()
        server = ObsMCP(names, TokenChecker(issuer.public_keys(), issuer.url, f"{self.base}/mcp", set(names)),
                        self.signer, issuer_url=issuer.url, resource_url=f"{self.base}/mcp")
        self._uv = uvicorn.Server(uvicorn.Config(build_app(server, issuer), port=port, log_level="warning"))
        self._th = threading.Thread(target=self._uv.run, daemon=True)
        self._th.start()
        for _ in range(200):
            if self._uv.started:
                break
            time.sleep(0.05)
        else:
            raise RuntimeError("obs-mcp did not start")

    def token(self, episode: str) -> str:
        r = self._httpx.post(f"{self.base}/oauth/token", data={
            "grant_type": "client_credentials", "client_id": "eval-runner", "client_secret": self.secret,
            "tenant": f"replay:{episode}", "scope": "obs:read", "resource": f"{self.base}/mcp"}, timeout=30)
        r.raise_for_status()
        return r.json()["access_token"]

    def toolbox(self, episode: str) -> Toolbox:
        from ..agent.toolbox import McpToolbox
        return McpToolbox(f"{self.base}/mcp", self.token(episode))

    def release(self, box: Toolbox) -> None:
        box.close()  # type: ignore[attr-defined]

    def close(self) -> None:
        self._uv.should_exit = True
        self._th.join(timeout=10)


@contextmanager
def transport(kind: str, tenants: dict[str, ObsTools]) -> Iterator[Transport]:
    t: Transport = McpTransport(tenants) if kind == "mcp" else LocalTransport(tenants)
    try:
        yield t
    finally:
        t.close()


# ---------------------------------------------------------------- one run
def run_one(system: str, episode: str, trial: int, box: Toolbox, signer: Signer, *,
            model_factory: Callable[[int], Any] | None = None, checkpointer: Any = None) -> dict[str, Any]:
    tracer = RunTracer()
    tools = RecordingToolbox(box, max_calls=40)
    started = datetime.now(UTC)
    t0 = time.perf_counter()
    out: dict[str, Any] = {}
    errors: list[str] = []
    if system in BASELINES:
        with tracer.span(f"invoke_agent {system}", **{"gen_ai.operation.name": "invoke_agent",
                                                      "gen_ai.agent.name": system}):
            try:
                verdict = BASELINES[system](tools.call)
            except Exception as e:  # a baseline that cannot run escalates; the error is kept
                verdict, errors = Verdict(escalate=True, rationale="baseline failed"), [str(e)[:300]]
        model_name = None
    else:
        from ..agent.graph import Run, investigate
        model = model_factory(trial) if model_factory else None
        model_name = getattr(model, "name", None)
        out = investigate(Run(tools=tools, model=model, tracer=tracer),
                          thread_id=f"{system}:{episode}:{trial}", checkpointer=checkpointer)
        verdict = Verdict(**out["verdict"])
        errors = out.get("errors", [])
    wall = time.perf_counter() - t0
    served = {**tools.evidence, **out.get("evidence", {})}
    tenant = f"replay:{episode}"
    citations = [{"id": i, "verified": i in served and signer.verify(tenant, served[i]),
                  "service": served.get(i, {}).get("service"), "claim": served.get(i, {}).get("claim")}
                 for i in verdict.evidence_ids]
    llm = out.get("llm_calls", [])
    return {"system": system, "description": SYSTEMS[system], "episode": episode, "trial": trial,
            "model": model_name, "started_at": started.isoformat(), "wall_s": round(wall, 3),
            "verdict": verdict.model_dump(), "check": out.get("check"), "citations": citations,
            "fallback": out.get("fallback"), "resumed": out.get("resumed", False), "errors": errors,
            "candidates": out.get("candidates"), "hypotheses": out.get("hypotheses"),
            "usage": {"tool_calls": len(tools.log), "llm_calls": len(llm),
                      "input_tokens": sum(c["input_tokens"] for c in llm),
                      "output_tokens": sum(c["output_tokens"] for c in llm)},
            "tool_calls": tools.log, "llm_calls": llm, "spans": tracer.spans()}


def run_eval(system: str, bundles: Path, out: Path, *, kind: str = "mcp", shard: int = 0, of: int = 1,
             trials: int = 1, model_factory: Callable[[int], Any] | None = None,
             log: Callable[[str], None] = print) -> list[Path]:
    if system not in SYSTEMS:
        raise ValueError(f"system must be one of {', '.join(SYSTEMS)}")
    if system in AGENT_SYSTEMS and model_factory is None:
        log(f"{system}: no model given; every run will fall back to the PageRank baseline")
    tenants = episodes(bundles)
    todo = [(e, k) for e in shard_of(list(tenants), shard, of) for k in range(1, trials + 1)
            if not (out / system / e / f"trial-{k}.json").exists()]
    log(f"{system}: {len(todo)} runs to do in shard {shard}/{of} ({len(tenants)} episodes, {trials} trial(s))")
    written: list[Path] = []
    if not todo:
        return written
    checkpointer = None
    if system in AGENT_SYSTEMS:
        import sqlite3

        from langgraph.checkpoint.sqlite import SqliteSaver
        out.mkdir(parents=True, exist_ok=True)
        checkpointer = SqliteSaver(sqlite3.connect(out / f"checkpoints-{system}-{shard}.sqlite",
                                                   check_same_thread=False))
    with transport(kind, {e: tenants[e] for e, _ in todo}) as tp:
        for episode, trial in todo:
            box = tp.toolbox(episode)
            try:
                rec = run_one(system, episode, trial, box, tp.signer, model_factory=model_factory,
                              checkpointer=checkpointer)
            finally:
                tp.release(box)
            path = out / system / episode / f"trial-{trial}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(rec, indent=1, sort_keys=True))
            tmp.replace(path)
            written.append(path)
            v = rec["verdict"]
            log(f"{system} {episode} t{trial}: {v['service'] or 'escalate'} / {v['mechanism'] or '-'} "
                f"({rec['wall_s']:.1f} s, {rec['usage']['tool_calls']} tools, {rec['usage']['llm_calls']} LLM"
                f"{', fallback ' + rec['fallback'] if rec['fallback'] else ''})")
    return written
