"""Two non-LLM baselines that use the same tools as the agent.

B0  most anomalous service: the first service in top_anomalies (robust z on RED and saturation signals).
B1  personalized PageRank on the anomaly-weighted call graph (the MonitorRank / MicroRCA family): a random walk
    that starts at anomalous services and moves along calls toward anomalous callees, so probability pools at the
    service where the symptoms bottom out.

Both answer with a service (or escalate when nothing is anomalous) and never a mechanism.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from typing import Any

from ..analyzers.traces import USERS
from .verdict import Verdict

CallTool = Callable[..., Any]          # call(tool_name, **args) -> parsed JSON result
RESTART_SCORE = 10.0                   # a container restart counts like a z of 10
DRAIN_SCORE = 4.0                      # traffic that stopped reporting


def anomaly_scores(top: dict[str, Any]) -> dict[str, float]:
    """Per service, the strongest anomaly: |robust z|, or a fixed score for restarts and silent services."""
    scores: dict[str, float] = defaultdict(float)
    for a in top.get("anomalies", []):
        if a["service"] in USERS:
            continue
        if a["signal"] == "restarts":
            s = RESTART_SCORE
        elif a["data"].get("z") is None:
            s = DRAIN_SCORE
        else:
            s = abs(float(a["data"]["z"]))
        scores[a["service"]] = max(scores[a["service"]], s)
    return dict(scores)


def most_anomalous(call: CallTool) -> Verdict:
    top = call("top_anomalies", minutes=30, limit=30)
    ranked, ids = [], []
    for a in top.get("anomalies", []):
        if a["service"] not in USERS and a["service"] not in ranked:
            ranked.append(a["service"])
            ids.append(a["id"])
    if not ranked:
        return Verdict(service=None, escalate=True, confidence=0.0, rationale="no anomalous service")
    return Verdict(service=ranked[0], confidence=0.5, evidence_ids=ids[:1], ranked=ranked,
                   rationale="the service with the strongest anomaly")


def personalized_pagerank(nodes: list[str], edges: list[tuple[str, str]], score: dict[str, float], *,
                          damping: float = 0.85, back: float = 0.1, iterations: int = 200) -> dict[str, float]:
    """Stationary distribution of a walk that follows calls toward anomalous callees.

    From u the walker goes to each callee v with weight score(v), back to each caller w with weight
    back * score(w), or stays with weight score(u); with probability 1 - damping it jumps to a service in
    proportion to its anomaly score.
    """
    eps = 1e-3
    s = {n: score.get(n, 0.0) + eps for n in nodes}
    callees, callers = defaultdict(set), defaultdict(set)
    for a, b in edges:
        if a != b:
            callees[a].add(b)
            callers[b].add(a)
    out: dict[str, dict[str, float]] = {}
    for u in nodes:
        w = {v: s[v] for v in callees[u]}
        for v in callers[u]:
            w[v] = w.get(v, 0.0) + back * s[v]
        w[u] = w.get(u, 0.0) + s[u]
        total = sum(w.values())
        out[u] = {v: x / total for v, x in w.items()}
    total_s = sum(s.values())
    tele = {n: s[n] / total_s for n in nodes}
    rank = dict(tele)
    for _ in range(iterations):
        nxt = {n: (1 - damping) * tele[n] for n in nodes}
        for u in nodes:
            for v, p in out[u].items():
                nxt[v] += damping * rank[u] * p
        if max(abs(nxt[n] - rank[n]) for n in nodes) < 1e-10:
            rank = nxt
            break
        rank = nxt
    return rank


def pagerank_rca(call: CallTool) -> Verdict:
    top = call("top_anomalies", minutes=30, limit=30)
    graph = call("service_graph", minutes=15)
    score = anomaly_scores(top)
    if not score:
        return Verdict(service=None, escalate=True, confidence=0.0, rationale="no anomalous service")
    edges = [(e["from"], e["to"]) for e in graph.get("edges", [])
             if e["from"] not in USERS and e["to"] not in USERS]
    nodes = sorted({n for e in edges for n in e} | set(score))
    rank = personalized_pagerank(nodes, edges, score)
    ranked = sorted(nodes, key=lambda n: (-rank[n], n))
    ids = [a["id"] for a in top.get("anomalies", []) if a["service"] == ranked[0]][:1]
    total = sum(rank.values())
    return Verdict(service=ranked[0], confidence=round(rank[ranked[0]] / total, 3), evidence_ids=ids,
                   ranked=ranked[:10], rationale="highest personalized PageRank on the anomaly-weighted call graph")


BASELINES: dict[str, Callable[[CallTool], Verdict]] = {"B0": most_anomalous, "B1": pagerank_rca}
