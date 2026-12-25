"""The agent under failures: replay real incidents while its own dependencies break or it is killed mid-step.

Every run is a separate process with its own state folder, working through obs-mcp with a real approval and
execution path. The cluster is simulated (SimCluster): it obeys every write, so a write made twice is counted
twice. A kill is a real SIGKILL; the run is then started again on the same state, as a supervisor would.
Labels are read only by `resilience report`.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import re
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..agent.llm import ChatModel, LLMError, LLMResult, OpenAICompatible, ScriptedModel
from ..agent.toolbox import Toolbox, ToolFailure
from ..evidence import Signer
from ..remediation.actuators import SimCluster
from ..remediation.approval import AutoApprover
from ..remediation.controller import McpActions, RemediationController
from ..remediation.gate import ActionGate
from ..remediation.journal import Journal
from ..replay.source import BundleSource, SourceUnavailableError
from ..replay.tools import ObsTools


@dataclass(frozen=True)
class Scenario:
    title: str
    source_down: str | None = None        # this telemetry backend answers every call with an error
    slow: str | None = None               # this one answers late
    flaky: float = 0.0                    # this share of tool calls fails with a dropped connection
    model_dies_after: int | None = None   # the model server stops answering after this many calls
    kill_at: str | None = None            # SIGKILL here, then start again
    runs: int = 1                         # deliver the same incident this many times


SCENARIOS = {
    "none": Scenario("nothing broken"),
    "model-dies": Scenario("model server dies after its first answer", model_dies_after=1),
    "metrics-down": Scenario("Prometheus down", source_down="metrics"),
    "traces-down": Scenario("Jaeger down", source_down="traces"),
    "traces-slow": Scenario("Jaeger slow on every query", slow="traces"),
    "flaky-tools": Scenario("30% of tool calls drop the connection", flaky=0.3),
    "kill-investigating": Scenario("killed while investigating", kill_at="agent.diagnose"),
    "kill-approved": Scenario("killed after approval, before the write", kill_at="after_approve"),
    "kill-before-write": Scenario("killed with the write journaled but not made", kill_at="after_begin"),
    "kill-after-write": Scenario("killed after the write, before it was recorded", kill_at="after_write"),
    "delivered-twice": Scenario("same incident delivered twice", runs=2),
}


# ---------------------------------------------------------------- broken dependencies
class FaultySource:
    """A telemetry source with one backend down or slow."""

    def __init__(self, inner: Any, sc: Scenario, slow_s: float):
        self.inner, self.sc, self.slow_s = inner, sc, slow_s

    def _get(self, source: str, *args: Any) -> Any:
        if self.sc.source_down == source:
            raise SourceUnavailableError(source, "injected outage")
        if self.sc.slow == source:
            time.sleep(self.slow_s)
        return getattr(self.inner, source if source != "traces" else "spans")(*args)

    def now(self) -> Any:
        return self.inner.now()

    def alert(self) -> Any:
        return self.inner.alert()

    def metrics(self, *a: Any) -> Any:
        return self._get("metrics", *a)

    def spans(self, *a: Any) -> Any:
        return self._get("traces", *a)

    def logs(self, *a: Any) -> Any:
        return self._get("logs", *a)

    def events(self, *a: Any) -> Any:
        return self._get("events", *a)


class FlakyToolbox:
    def __init__(self, inner: Toolbox, rate: float, seed: str):
        self.inner, self.rate, self.rng = inner, rate, random.Random(seed)

    def call(self, tool: str, **args: Any) -> Any:
        if self.rng.random() < self.rate:
            raise ToolFailure(f"{tool}: connection dropped (injected)", kind="transient")
        return self.inner.call(tool, **args)


class DyingModel:
    """Answers `after` times, then behaves like a server that is gone."""

    def __init__(self, inner: ChatModel, after: int):
        self.inner, self.left, self.name = inner, after, inner.name

    def complete(self, messages: list[dict[str, str]], **kw: Any) -> LLMResult:
        if self.left <= 0:
            raise LLMError("transient", "ConnectError (injected)")
        self.left -= 1
        return self.inner.complete(messages, **kw)


_ID = re.compile(r"\[(ev:[^\]]+)\]")


def rule_model() -> ScriptedModel:
    """A stand-in for tests: blames the tools' top candidate and proposes to roll its last change back."""
    def top(m: list[dict[str, str]]) -> str:
        return m[-1]["content"].split("CANDIDATES")[1].splitlines()[2].split(" | ")[0]

    def cite(m: list[dict[str, str]]) -> list[str]:
        ids = list(dict.fromkeys(_ID.findall(m[-1]["content"])))
        return ([i for i in ids if f":{top(m)}:" in i] or ids)[:3]
    return ScriptedModel({
        "hypotheses": lambda m: {"hypotheses": [{"reasoning": "top candidate", "service": top(m),
                                                 "mechanism": "error_injection", "evidence_ids": cite(m)}],
                                 "probe": top(m)},
        "verdict": lambda m: {"reasoning": "top candidate", "service": top(m), "mechanism": "error_injection",
                              "evidence_ids": cite(m), "confidence": 80, "decision": "root_cause"},
        "action": lambda m: {"reasoning": "undo the change", "action": "rollback_config_change"}}, name="rule")


# ---------------------------------------------------------------- one run, in its own process
def child(bundles: Path, episode: str, scenario: str, state: Path, *, model_url: str | None = None,
          model: str = "qwen3-4b", slow_s: float = 5.0) -> dict[str, Any]:
    from langgraph.checkpoint.sqlite import SqliteSaver

    from ..obsmcp.server import LocalServer
    from ..obsmcp.tokens import EXECUTE, PROPOSE, READ
    from .runner import run_one

    sc, tenant, t0 = SCENARIOS[scenario], f"replay:{episode}", time.perf_counter()
    state.mkdir(parents=True, exist_ok=True)
    llm: Any = OpenAICompatible(model_url, model, seed=1001) if model_url else rule_model()
    if sc.model_dies_after is not None:
        llm = DyingModel(llm, sc.model_dies_after)
    journal, cluster = Journal(state / "journal.sqlite"), SimCluster(state / "cluster.sqlite")
    gate = ActionGate(tenant, journal, cluster)
    signer = Signer(journal.secret("evidence"))
    tools = ObsTools(FaultySource(BundleSource(bundles / "episodes" / episode), sc, slow_s))
    saver = SqliteSaver(sqlite3.connect(state / "checkpoints.sqlite", check_same_thread=False))
    with LocalServer({tenant: tools}, signer, {"agent": [READ, PROPOSE], "remediator": [EXECUTE, READ]},
                     gates={tenant: gate}) as srv:
        box, hands = srv.toolbox("agent", tenant), srv.toolbox("remediator", tenant)
        try:
            seen = FlakyToolbox(box, sc.flaky, f"{episode}:{scenario}") if sc.flaky else box
            run = run_one("B2", episode, 1, seen, signer, model_factory=lambda _: llm, checkpointer=saver,
                          tenant=tenant, propose=True)
            outcome = RemediationController(McpActions(box, hands), AutoApprover(), gate.approvals,
                                            journal).handle(run.get("proposal"))
        finally:
            srv.release(box)
            srv.release(hands)
    rec = {"verdict": run["verdict"], "fallback": run["fallback"], "resumed": run["resumed"], "errors": run["errors"],
           "resilience": run["resilience"], "usage": run["usage"], "model": run["model"], "proposal": run["proposal"],
           "remediation": outcome, "seconds": round(time.perf_counter() - t0, 1)}
    tmp = state / "result.tmp"
    tmp.write_text(json.dumps(rec, indent=1, sort_keys=True, default=str), encoding="utf-8")
    tmp.replace(state / "result.json")
    journal.close()
    cluster.close()
    return rec


# ---------------------------------------------------------------- the suite
def pick(names: Iterable[str], count: int) -> list[str]:
    """A fixed pseudo-random sample of episodes, chosen by name only."""
    return sorted(names, key=lambda e: hashlib.sha256(f"resilience:{e}".encode()).hexdigest())[:count]


def sample(bundles: Path, count: int) -> list[str]:
    from .runner import episodes
    return pick(episodes(bundles), count)


def _run_case(bundles: Path, out: Path, episode: str, name: str, extra: list[str], timeout_s: float) -> dict[str, Any]:
    sc, state = SCENARIOS[name], out / name / episode
    cmd = [sys.executable, "-m", "nightshift.cli", "resilience", "child", "--bundles", str(bundles), "--episode",
           episode, "--scenario", name, "--state", str(state), *extra]
    state.mkdir(parents=True, exist_ok=True)
    starts: list[dict[str, Any]] = []

    def start(kill_at: str | None) -> int | None:
        env = {k: v for k, v in os.environ.items() if k != "NIGHTSHIFT_CRASH_AT"} | {"PYTHONIOENCODING": "utf-8"}
        if kill_at:
            env["NIGHTSHIFT_CRASH_AT"] = kill_at
        t0 = time.perf_counter()
        with (state / "log.txt").open("ab") as log:
            try:
                code: int | None = subprocess.run(cmd, stdout=log, stderr=log, env=env, timeout=timeout_s,
                                                  check=False).returncode
            except subprocess.TimeoutExpired:
                code = None
        starts.append({"exit": code, "kill_at": kill_at, "seconds": round(time.perf_counter() - t0, 1)})
        return code

    for _ in range(sc.runs):
        # A run that ends normally never reached the kill point (nothing was approved, say): don't run it again.
        if start(sc.kill_at) != 0 and sc.kill_at:
            start(None)
    path = state / "result.json"
    result = json.loads(path.read_text(encoding="utf-8")) if path.exists() and starts[-1]["exit"] == 0 else None
    cluster = SimCluster(state / "cluster.sqlite")
    writes = cluster.writes()
    cluster.close()
    rec = {"episode": episode, "scenario": name, "starts": starts, "result": result, "writes": writes,
           "killed": bool(sc.kill_at) and len(starts) > 1}
    (state / "case.json").write_text(json.dumps(rec, indent=1, sort_keys=True), encoding="utf-8")
    return rec


def run_suite(bundles: Path, out: Path, *, scenarios: list[str] | None = None, count: int = 12, shard: int = 0,
              of: int = 1, jobs: int = 1, model_url: str | None = None, model: str = "qwen3-4b", slow_s: float = 5.0,
              timeout_s: float = 2400.0) -> int:
    names = scenarios or list(SCENARIOS)
    if unknown := set(names) - set(SCENARIOS):
        raise SystemExit(f"unknown scenario(s) {', '.join(sorted(unknown))}; one of {', '.join(SCENARIOS)}")
    cases = [(e, n) for e in sample(bundles, count) for n in names]
    todo = [c for i, c in enumerate(cases) if i % of == shard and not (out / c[1] / c[0] / "case.json").exists()]
    extra = ["--slow-s", str(slow_s), "--model", model, *(["--model-url", model_url] if model_url else [])]
    print(f"resilience: {len(todo)} runs in shard {shard}/{of} ({len(cases)} in all)", flush=True)
    failed = 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for r in pool.map(lambda c: _run_case(bundles, out, c[0], c[1], extra, timeout_s), todo):
            res = r["result"]
            failed += res is None
            what = "DID NOT FINISH" if res is None else (f"{res['verdict']['service'] or 'escalate'}, "
                                                         f"{res['remediation']['status']}")
            print(f"  {r['scenario']:18} {r['episode']}: {what}, {len(r['writes'])} write(s)"
                  f"{', killed and resumed' if r['killed'] else ''}, {sum(s['seconds'] for s in r['starts']):.0f} s",
                  flush=True)
    return 1 if failed else 0


# ---------------------------------------------------------------- the table
def load_results(runs: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(runs.glob("**/case.json"))]


def summarise(cases: list[dict[str, Any]], labels: Path | None = None) -> dict[str, Any]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in cases:
        groups[c["scenario"]].append(c)
    rows = []
    for name in [n for n in SCENARIOS if n in groups]:
        g = groups[name]
        done = [c for c in g if c["result"]]
        right = acted_wrong = None
        if labels is not None:
            truth = {c["episode"]: json.loads((labels / f"{c['episode']}.json").read_text(encoding="utf-8"))
                     ["root_cause_service"] for c in g}
            right = sum(not c["result"]["verdict"]["escalate"] and
                        c["result"]["verdict"]["service"] == truth[c["episode"]] for c in done)
            acted_wrong = sum(any(w["service"] != truth[c["episode"]] for w in c["writes"]) for c in g)
        rows.append({"scenario": name, "title": SCENARIOS[name].title, "runs": len(g), "completed": len(done),
                     "right_service": right, "degraded": sum(bool(c["result"]["fallback"]) for c in done),
                     "kill_at": SCENARIOS[name].kill_at, "killed": sum(c["killed"] for c in g),
                     "resumed": sum(bool(c["result"]["resumed"]) for c in done),
                     "acted": sum(bool(c["writes"]) for c in g), "acted_wrong": acted_wrong,
                     "writes": sum(len(c["writes"]) for c in g),
                     "duplicate_writes": sum(max(len(c["writes"]) - 1, 0) for c in g),   # one incident, one write
                     "median_s": round(statistics.median(sum(s["seconds"] for s in c["starts"]) for c in g), 1)})
    return {"runs": len(cases), "rows": rows, "duplicate_writes": sum(r["duplicate_writes"] for r in rows),
            "completed": sum(r["completed"] for r in rows),
            "model": next((c["result"]["model"] for c in cases if c["result"]), None)}


def markdown(res: dict[str, Any]) -> str:
    out = ["| What breaks | Runs | Finished | Right service | Fell back to rules | Killed | Acted "
           "| On the wrong service | Duplicate writes |", "|---|---|---|---|---|---|---|---|---|"]
    for r in res["rows"]:
        right = "-" if r["right_service"] is None else f"{r['right_service']}/{r['runs']}"
        out.append(f"| {r['title']} | {r['runs']} | {r['completed']}/{r['runs']} | {right} | {r['degraded']} | "
                   f"{r['killed'] if r['kill_at'] else '-'} | {r['acted']} | "
                   f"{'-' if r['acted_wrong'] is None else r['acted_wrong']} | {r['duplicate_writes']} |")
    return "\n".join([*out, "", f"{res['runs']} runs with {res['model']}, {res['completed']} finished, "
                                f"{res['duplicate_writes']} duplicate writes."])
