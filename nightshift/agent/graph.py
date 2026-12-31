"""Agent graph v0.

    triage -> [metrics, traces, logs, changes] (parallel) -> judge -> hypothesize (LLM) -> probe -> diagnose (LLM)
           -> check [-> propose (LLM)]

Tools crunch the numbers; the model reads short, citable facts and decides. Code verifies everything the model
cites, and when the model is unavailable or over budget, the run falls back to the PageRank baseline and says so.
The optional last step picks an action to propose. It never runs one: that is nightshift.remediation's job.
"""

from __future__ import annotations

import json
import operator
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Annotated, Any, TypedDict

from langgraph.graph import END, START, StateGraph

from ..analyzers.traces import USERS
from ..eval.baselines import anomaly_scores, personalized_pagerank
from ..eval.verdict import MECHANISMS, Verdict
from ..remediation.journal import crashpoint
from .llm import ChatModel, LLMError
from .toolbox import RecordingToolbox, ToolFailure
from .tracing import RunTracer

MECHANISM_HINTS = {
    "error_injection": "a service returns errors for some or all requests",
    "dependency_unreachable": "a service cannot reach a dependency; calls to it fail or time out",
    "cpu_saturation": "a service burns CPU; it gets slow under its CPU limit",
    "gc_pressure": "a runtime spends its time in garbage collection; latency spikes",
    "memory_leak": "memory grows until the container is OOM-killed and restarts",
    "queue_backlog": "a consumer falls behind or stops; lag grows, its processing rate drops",
    "datastore_oom": "a datastore runs out of memory; its clients get errors",
    "db_lock_contention": "database locks; queries wait and time out",
    "latency_injection": "a service answers, but slowly",
    "traffic_surge": "far more requests than usual arrive at the front door",
    "readiness_failure": "pods are not ready; traffic to the service is refused",
    "telemetry_cardinality": "a metric explodes in series count",
    "agent_runaway_loop": "an AI assistant loops, calling tools again and again",
    "llm_provider_latency": "the LLM provider behind a service is slow",
    "client_side_slowdown": "the browser or client is slow; servers look fine",
    "network_latency": "the network to and from one service is slow; every call it serves or makes takes longer",
    "packet_loss": "the network of one service drops packets; its calls retry, time out and fail",
    "memory_pressure": "a container is pushed past its memory limit; it is OOM-killed and restarts",
}

SYSTEM = (
    "You are NightShift, an on-call SRE investigating a live incident in a microservice shop. You get facts that "
    "tools computed from metrics, traces, logs and Kubernetes events. Each fact has an id in brackets. Find the "
    "root-cause service: where the problem starts, not every service that shows symptoms. A caller that fails "
    "because its callee fails is a symptom; the deepest anomalous service on the call path is usually the cause. "
    "Cite only ids you were given. Escalate when the facts do not point to one service.")


PATH_DELAY_SCORE = 15.0                         # set on training incidents only


def _merge(a: dict, b: dict) -> dict:
    return {**a, **b}


class State(TypedDict, total=False):
    alert: dict[str, Any]
    services: list[str]
    edges: list[list[str]]
    evidence: Annotated[dict[str, dict[str, Any]], _merge]
    findings: Annotated[list[dict[str, Any]], operator.add]
    candidates: list[dict[str, Any]]
    hypotheses: list[dict[str, Any]]
    verdict: dict[str, Any]
    check: dict[str, Any]
    proposal: dict[str, Any] | None
    llm_calls: Annotated[list[dict[str, Any]], operator.add]
    errors: Annotated[list[str], operator.add]
    fallback: str | None


@dataclass
class Budget:
    tool_calls: int = 40
    llm_calls: int = 3
    max_output_tokens: int = 700
    digest_items: int = 40
    wall_s: float = 1800.0


@dataclass
class Run:
    """Everything one investigation needs, shared by the nodes."""
    tools: RecordingToolbox
    model: ChatModel | None
    tracer: RunTracer
    budget: Budget = field(default_factory=Budget)
    root: Any = None
    propose: bool = False                       # also pick a remediation to propose
    clock: Callable[[], float] = time.monotonic
    started: float | None = None

    def out_of_time(self) -> bool:
        return self.started is not None and self.clock() - self.started > self.budget.wall_s


# ---------------------------------------------------------------- helpers
def _evidence(result: Any) -> dict[str, dict[str, Any]]:
    from ..evidence import collect
    return {e["id"]: e for e in collect(result)}


def _call(run: Run, tool: str, **args: Any) -> Any:
    if run.out_of_time():
        raise ToolFailure(f"{tool}: wall-clock budget of {run.budget.wall_s:.0f} s used up", kind="budget")
    with run.tracer.span(f"execute_tool {tool}", **{"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": tool,
                                                     "nightshift.tool.args": json.dumps(args, sort_keys=True)}) as sp:
        out = run.tools.call(tool, **args)
        sp.set_attribute("nightshift.evidence.count", len(_evidence(out)))
        return out


def _node(run: Run, name: str, fn: Callable[[State], dict[str, Any]]) -> Callable[[State], dict[str, Any]]:
    def wrapped(state: State) -> dict[str, Any]:
        crashpoint(f"agent.{name}")
        with run.tracer.span(f"agent.{name}", parent=run.root, **{"nightshift.node": name}):
            try:
                return fn(state)
            except ToolFailure as e:
                return {"errors": [f"{name}: {e}"]}
    return wrapped


# ---------------------------------------------------------------- nodes
def triage(run: Run, state: State) -> dict[str, Any]:
    alert = _call(run, "get_alert") or {}
    try:
        graph = _call(run, "service_graph", minutes=15)
    except ToolFailure as e:                        # no traces: go on with the alert and the other sources
        return {"alert": alert, "services": [], "edges": [], "errors": [f"triage: {e}"]}
    services = sorted(s for s in graph.get("services", []) if s not in USERS)
    edges = [[e["from"], e["to"]] for e in graph.get("edges", []) if e["from"] not in USERS and e["to"] not in USERS]
    return {"alert": alert, "services": services, "edges": edges}


def metrics_specialist(run: Run, state: State) -> dict[str, Any]:
    top = _call(run, "top_anomalies", minutes=30, limit=20)
    return {"evidence": _evidence(top), "findings": [{"specialist": "metrics", "scores": anomaly_scores(top),
                                                      "order": (top.get("order") or {}).get("data")}]}


def traces_specialist(run: Run, state: State) -> dict[str, Any]:
    cp = _call(run, "trace_critical_path", minutes=15)
    scores: dict[str, float] = defaultdict(float)
    for e in cp.get("error_origins", []):
        scores[e["service"]] += e["data"].get("count", 0) / max(e["data"].get("of_total", 1), 1)
    slow: dict[str, float] = defaultdict(float)
    for e in cp.get("slow_operations", []):
        d = e["data"]
        ratio = (d.get("incident_ms") or 0) / max(d.get("baseline_ms") or 1, 1)
        slow[d.get("callee") or e["service"]] = max(slow[d.get("callee") or e["service"]], ratio)
    return {"evidence": _evidence(cp), "findings": [{"specialist": "traces", "error_origin_share": dict(scores),
                                                     "slowdown": dict(slow),
                                                     "path_delay": {e["service"]: e["data"]["lost_ms"]
                                                                    for e in cp.get("path_delays", [])}}]}


def logs_specialist(run: Run, state: State) -> dict[str, Any]:
    pats = _call(run, "log_patterns", min_severity="WARN", minutes=15)
    counts: dict[str, int] = defaultdict(int)
    for e in pats:
        counts[e["service"]] += 1
    return {"evidence": _evidence(pats), "findings": [{"specialist": "logs", "new_templates": dict(counts)}]}


def changes_specialist(run: Run, state: State) -> dict[str, Any]:
    changes = _call(run, "recent_changes", minutes=60)[:15]
    counts: dict[str, int] = defaultdict(int)
    for e in changes:
        counts[e["service"]] += 1
    return {"evidence": _evidence(changes), "findings": [{"specialist": "changes", "events": dict(counts)}]}


def judge(run: Run, state: State) -> dict[str, Any]:
    """Reject anything that is not signed evidence, then score candidate services in code."""
    unsigned = sorted(i for i, e in state.get("evidence", {}).items() if not isinstance(e.get("sig"), str))
    f = {x["specialist"]: x for x in state.get("findings", [])}
    z = f.get("metrics", {}).get("scores", {})
    order = f.get("metrics", {}).get("order") or {}
    deepest = set(order.get("candidates") or [])
    rank = personalized_pagerank(sorted(set(state.get("services", [])) | set(z)),
                                 [tuple(e) for e in state.get("edges", [])], z) if z else {}
    rows = []
    for s in sorted(set(state.get("services", [])) | set(z)):
        row = {"service": s, "z": round(z.get(s, 0.0), 1), "no_anomalous_callee": s in deepest,
               "error_origin_share": round(f.get("traces", {}).get("error_origin_share", {}).get(s, 0.0), 2),
               "slowdown_x": round(f.get("traces", {}).get("slowdown", {}).get(s, 0.0), 1),
               "path_delay_ms": round(f.get("traces", {}).get("path_delay", {}).get(s, 0.0)),
               "new_log_templates": f.get("logs", {}).get("new_templates", {}).get(s, 0),
               "k8s_events": f.get("changes", {}).get("events", {}).get(s, 0),
               "pagerank": round(rank.get(s, 0.0), 3)}
        row["score"] = round(min(row["z"], 50) / 10 + 2 * row["no_anomalous_callee"] + 3 * row["error_origin_share"]
                             + min(row["slowdown_x"], 20) / 5 + min(row["new_log_templates"], 3)
                             + PATH_DELAY_SCORE * (row["path_delay_ms"] > 0)
                             + min(row["k8s_events"], 2) + 10 * row["pagerank"], 2)
        if row["score"] > 0.5:
            rows.append(row)
    rows.sort(key=lambda r: (-r["score"], r["service"]))
    out: dict[str, Any] = {"candidates": rows[:8]}
    if unsigned:
        out["errors"] = [f"judge: {len(unsigned)} unsigned evidence items ignored"]
    return out


def _digest(state: State, services: list[str] | None, limit: int) -> list[dict[str, Any]]:
    """The facts to show the model: those about the given services first, then the rest; config events last. The same
    fact found again by a later, narrower tool call has another id; only the first is shown, since repeats would use
    up the limit and earlier answers cite the first."""
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    for e in state.get("evidence", {}).values():
        if isinstance(e.get("sig"), str):
            seen.setdefault((e["service"], e["claim"]), e)
    ev = list(seen.values())
    pri = {s: i for i, s in enumerate(services or [])}
    ev.sort(key=lambda e: (pri.get(e["service"], 99), e["kind"] == "changes", e["id"]))
    return ev[:limit]


def _facts(items: list[dict[str, Any]]) -> str:
    return "\n".join(f"[{e['id']}] {e['claim']}" for e in items)


def _table(rows: list[dict[str, Any]]) -> str:
    cols = ["service", "z", "no_anomalous_callee", "error_origin_share", "slowdown_x", "path_delay_ms",
            "new_log_templates", "k8s_events", "pagerank"]
    return "\n".join([" | ".join(cols)] + [" | ".join(str(r[c]) for c in cols) for r in rows])


def _alert_text(alert: dict[str, Any]) -> str:
    firing = "; ".join(f"{s}: {', '.join(v)}" for s, v in sorted((alert.get("firing") or {}).items()))
    return f"{alert.get('summary', 'no alert')} (fired {alert.get('fired_at', '?')}). Firing: {firing or 'n/a'}"


def _ask(run: Run, state: State, name: str, user: str, schema: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
    if run.model is None:
        raise LLMError("unavailable", "no model configured")
    if len(state.get("llm_calls", [])) >= run.budget.llm_calls:
        raise LLMError("budget", "LLM-call budget used up")
    if run.out_of_time():
        raise LLMError("budget", f"wall-clock budget of {run.budget.wall_s:.0f} s used up")
    messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}]
    with run.tracer.span(f"chat {run.model.name}", **{"gen_ai.operation.name": "chat",
                                                      "gen_ai.request.model": run.model.name,
                                                      "gen_ai.request.max_tokens": run.budget.max_output_tokens,
                                                      "nightshift.step": name}) as sp:
        res = run.model.complete(messages, schema=schema, schema_name=name,
                                 max_tokens=run.budget.max_output_tokens)
        sp.set_attribute("gen_ai.response.model", res.model)
        sp.set_attribute("gen_ai.usage.input_tokens", res.input_tokens)
        sp.set_attribute("gen_ai.usage.output_tokens", res.output_tokens)
    record = {"step": name, "model": res.model, "input_tokens": res.input_tokens, "output_tokens": res.output_tokens,
              "latency_s": round(res.latency_s, 2), "attempts": res.attempts, "prompt": user, "output": res.text}
    return res.parsed, record


def _service_enum(state: State) -> list[str]:
    return sorted({r["service"] for r in state.get("candidates", [])} | set(state.get("services", []))) or ["unknown"]


def hypothesize(run: Run, state: State) -> dict[str, Any]:
    cands = state.get("candidates", [])
    if not cands:
        return {"hypotheses": []}
    facts = _digest(state, [r["service"] for r in cands], run.budget.digest_items)
    ids = [e["id"] for e in facts]
    services = _service_enum(state)
    schema = {"type": "object", "additionalProperties": False, "required": ["hypotheses", "probe"], "properties": {
        "hypotheses": {"type": "array", "minItems": 1, "maxItems": 3, "items": {
            "type": "object", "additionalProperties": False,
            "required": ["reasoning", "service", "mechanism", "evidence_ids"],
            "properties": {"reasoning": {"type": "string", "maxLength": 300},
                           "service": {"type": "string", "enum": services},
                           "mechanism": {"type": "string", "enum": list(MECHANISMS)},
                           "evidence_ids": {"type": "array", "maxItems": 4,
                                            "items": {"type": "string", "enum": ids}}}}},
        "probe": {"type": "string", "enum": services}}}
    user = (f"ALERT: {_alert_text(state.get('alert', {}))}\n\n"
            f"CANDIDATES (scored by tools; z = strongest robust z-score, pagerank = random walk toward anomalous "
            f"callees):\n{_table(cands)}\n\nFACTS:\n{_facts(facts)}\n\n"
            "MECHANISMS: " + "; ".join(f"{k}: {v}" for k, v in MECHANISM_HINTS.items()) + "\n\n"
            "Give up to 3 hypotheses (most likely first), each a root-cause service and mechanism with the ids that "
            "support it, and the one service to probe next to tell the top two apart.")
    try:
        parsed, rec = _ask(run, state, "hypotheses", user, schema)
    except LLMError as e:
        return {"hypotheses": [], "errors": [f"hypothesize: {e}"]}
    return {"hypotheses": [*parsed["hypotheses"], {"probe": parsed["probe"]}], "llm_calls": [rec]}


def probe(run: Run, state: State) -> dict[str, Any]:
    hyps = [h for h in state.get("hypotheses", []) if "service" in h]
    want = [x["probe"] for x in state.get("hypotheses", []) if "probe" in x] + [h["service"] for h in hyps]
    targets = list(dict.fromkeys(want))[:2]
    found: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    for svc in targets:
        for tool, args in (("trace_critical_path", {"minutes": 15}),
                           ("log_patterns", {"min_severity": "INFO", "minutes": 15}), ("get_runbook", {})):
            try:
                found |= _evidence(_call(run, tool, service=svc, **args))
            except ToolFailure as e:                 # one missing source must not cost the others
                errors.append(f"probe: {e}")
    return {"evidence": found, **({"errors": errors} if errors else {})}


def diagnose(run: Run, state: State) -> dict[str, Any]:
    cands = state.get("candidates", [])
    if not cands:
        return {"verdict": Verdict(escalate=True, rationale="no anomalous service found").model_dump()}
    hyps = [h for h in state.get("hypotheses", []) if "service" in h]
    focus = list(dict.fromkeys([h["service"] for h in hyps] + [r["service"] for r in cands]))
    facts = [e for e in _digest(state, focus, run.budget.digest_items + 10) if e["kind"] != "runbook"]
    books = [e for e in state.get("evidence", {}).values() if e["kind"] == "runbook"]
    ids = [e["id"] for e in facts + books]
    services = _service_enum(state)
    schema = {"type": "object", "additionalProperties": False,
              "required": ["reasoning", "service", "mechanism", "evidence_ids", "confidence", "decision"],
              "properties": {"reasoning": {"type": "string", "maxLength": 600},
                             "service": {"type": "string", "enum": services},
                             "mechanism": {"type": "string", "enum": list(MECHANISMS)},
                             "evidence_ids": {"type": "array", "minItems": 1, "maxItems": 6,
                                              "items": {"type": "string", "enum": ids}},
                             "confidence": {"type": "integer", "minimum": 0, "maximum": 100},
                             "decision": {"type": "string", "enum": ["root_cause", "escalate"]}}}
    hyp_text = "\n".join(f"- {h['service']} / {h['mechanism']}: {h['reasoning']} {h['evidence_ids']}" for h in hyps)
    book_text = "\n".join(f"[{b['id']}] {b['service']}: depends on {b['data'].get('depends_on', [])}; "
                          f"usual failures: {b['data'].get('usual_failures', [])}" for b in books)
    user = (f"ALERT: {_alert_text(state.get('alert', {}))}\n\nCANDIDATES:\n{_table(cands)}\n\n"
            f"HYPOTHESES SO FAR:\n{hyp_text or '(none)'}\n\nFACTS:\n{_facts(facts)}\n\nRUNBOOKS:\n{book_text or '-'}"
            "\n\nMECHANISMS: " + "; ".join(f"{k}: {v}" for k, v in MECHANISM_HINTS.items()) + "\n\n"
            "Decide the root-cause service and mechanism. Cite 1 to 6 ids that support it and give a confidence "
            "from 0 to 100. Then the decision: \"root_cause\" when the facts point to one service (the usual case; "
            "you are the on-call engineer and this is your answer), or \"escalate\" only when they do not point to "
            "any one service and you cannot name a cause.")
    try:
        parsed, rec = _ask(run, state, "verdict", user, schema)
    except LLMError as e:
        return {"verdict": _fallback(state).model_dump(), "fallback": "B1", "errors": [f"diagnose: {e}"]}
    ranked = list(dict.fromkeys([parsed["service"]] + [h["service"] for h in hyps] + [r["service"] for r in cands]))
    v = Verdict(service=parsed["service"], mechanism=parsed["mechanism"], confidence=parsed["confidence"] / 100,
                evidence_ids=parsed["evidence_ids"], escalate=parsed["decision"] == "escalate",
                rationale=parsed["reasoning"],
                ranked=ranked[:10])
    return {"verdict": v.model_dump(), "llm_calls": [rec]}


def _fallback(state: State) -> Verdict:
    """The PageRank baseline's answer from the candidates already computed, marked as degraded."""
    cands = sorted(state.get("candidates", []), key=lambda r: (-r["pagerank"], -r["score"], r["service"]))
    if not cands:
        return Verdict(escalate=True, rationale="model unavailable and nothing anomalous")
    top = cands[0]["service"]
    ids = [e["id"] for e in state.get("evidence", {}).values() if e["service"] == top and e["kind"] == "metrics"][:2]
    return Verdict(service=top, confidence=0.3, evidence_ids=ids, ranked=[c["service"] for c in cands],
                   rationale="degraded: model unavailable, PageRank baseline answer")


def check(run: Run, state: State) -> dict[str, Any]:
    """Every cited id must be evidence this run was served; drop the rest and lower confidence if nothing cited is
    about the named service."""
    v = Verdict(**state.get("verdict", {}))
    ledger = state.get("evidence", {})
    verified = [i for i in v.evidence_ids if i in ledger]
    about = [i for i in verified if ledger[i]["service"] == v.service]
    report = {"cited": len(v.evidence_ids), "verified": len(verified), "about_service": len(about),
              "dropped": [i for i in v.evidence_ids if i not in ledger]}
    v.evidence_ids = verified
    if v.service and not about:
        v.confidence = min(v.confidence, 0.3)
        report["note"] = "no verified citation is about the named service"
    return {"verdict": v.model_dump(), "check": report}


ACTION_HINTS = {
    "rollback_config_change": "undo the most recent configuration change made to that service",
    "restart_deployment": "replace that service's pods; clears a bad in-memory state, not a bad configuration",
    "scale_deployment": "add one replica of that service; helps only when it is short of capacity",
    "none": "no safe action fits; hand over to a person",
}


def propose(run: Run, state: State) -> dict[str, Any]:
    """Pick one action for the service already named. The service and the evidence come from the checked verdict,
    not from this answer. A degraded or escalated verdict proposes nothing."""
    v = state.get("verdict", {})
    if v.get("escalate") or not v.get("service") or state.get("fallback"):
        return {"proposal": None}
    ledger = state.get("evidence", {})
    cited = [ledger[i] for i in v["evidence_ids"] if i in ledger]
    changes = sorted((e for e in ledger.values() if e["kind"] == "changes"),
                     key=lambda e: str(e["data"].get("time")), reverse=True)[:8]
    book = next((e["data"] for e in ledger.values() if e["kind"] == "runbook" and e["service"] == v["service"]), {})
    schema = {"type": "object", "additionalProperties": False, "required": ["reasoning", "action"], "properties": {
        "reasoning": {"type": "string", "maxLength": 300}, "action": {"type": "string", "enum": list(ACTION_HINTS)}}}
    user = (f"ALERT: {_alert_text(state.get('alert', {}))}\n\nDIAGNOSIS: {v['service']} / {v['mechanism']}\n\n"
            f"EVIDENCE:\n{_facts(cited) or '-'}\n\nRECENT CHANGES (newest first):\n{_facts(changes) or '(none)'}\n\n"
            f"RUNBOOK safe first moves for {v['service']}: {'; '.join(book.get('safe_actions', [])) or '-'}\n\n"
            f"ACTIONS on {v['service']}: " + "; ".join(f"{k}: {t}" for k, t in ACTION_HINTS.items()) + "\n\n"
            "Choose the one action most likely to end this incident. Policy and a person decide whether it runs.")
    try:
        parsed, rec = _ask(run, state, "action", user, schema)
    except LLMError as e:
        return {"proposal": None, "errors": [f"propose: {e}"]}
    action = None if parsed["action"] == "none" else {
        "action": parsed["action"], "service": v["service"], "evidence_ids": v["evidence_ids"],
        "confidence": v["confidence"], "reason": parsed["reasoning"]}
    return {"proposal": action, "llm_calls": [rec]}


# ---------------------------------------------------------------- the graph
SPECIALISTS = {"metrics": metrics_specialist, "traces": traces_specialist, "logs": logs_specialist,
               "changes": changes_specialist}


def build(run: Run, checkpointer: Any = None) -> Any:
    g = StateGraph(State)
    g.add_node("triage", _node(run, "triage", lambda s: triage(run, s)))
    for name, fn in SPECIALISTS.items():
        g.add_node(name, _node(run, name, lambda s, fn=fn: fn(run, s)))
        g.add_edge("triage", name)
    for name, fn in [("judge", judge), ("hypothesize", hypothesize), ("probe", probe), ("diagnose", diagnose),
                     ("check", check)]:
        g.add_node(name, _node(run, name, lambda s, fn=fn: fn(run, s)))
    g.add_edge(START, "triage")
    g.add_edge(list(SPECIALISTS), "judge")
    g.add_edge("judge", "hypothesize")
    g.add_edge("hypothesize", "probe")
    g.add_edge("probe", "diagnose")
    g.add_edge("diagnose", "check")
    if run.propose:
        g.add_node("propose", _node(run, "propose", lambda s: propose(run, s)))
        g.add_edge("check", "propose")
        g.add_edge("propose", END)
    else:
        g.add_edge("check", END)
    return g.compile(checkpointer=checkpointer)


def investigate(run: Run, *, thread_id: str = "run", checkpointer: Any = None) -> dict[str, Any]:
    """Run (or resume, when the checkpointer already holds an unfinished run of this thread) one investigation."""
    app = build(run, checkpointer)
    config = {"configurable": {"thread_id": thread_id}, "recursion_limit": 30}
    resume = False
    if checkpointer is not None:
        snap = app.get_state(config)
        if snap.values and not snap.next and "check" in snap.values:
            return {**snap.values, "resumed": True}       # finished before the process died; nothing to redo
        resume = bool(snap.values) and bool(snap.next)
    run.started = run.clock()
    with run.tracer.span("invoke_agent nightshift", **{"gen_ai.operation.name": "invoke_agent",
                                                       "gen_ai.agent.name": "nightshift", "nightshift.resumed": resume
                                                       }) as root:
        run.root = root
        # sync: a step's checkpoint is on disk before the next step starts, so a kill loses at most one step
        extra = {"durability": "sync"} if checkpointer is not None else {}
        out = app.invoke(None if resume else {}, config, **extra)
    return {**out, "resumed": resume}
