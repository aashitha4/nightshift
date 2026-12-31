"""Graders read only stored runs and the sealed labels, so fixing a grader never needs a rerun."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any

from .runner import SYSTEMS


def wilson(k: float, n: int, z: float = 1.96) -> tuple[float, float]:
    """95% Wilson score interval for k successes in n trials (k may be fractional: see grade())."""
    if n == 0:
        return (0.0, 0.0)
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (round(max(0.0, c - h), 3), round(min(1.0, c + h), 3))


def mcnemar_exact(b: int, c: int) -> float:
    """Two-sided exact McNemar p-value from the discordant counts (b: only A right, c: only B right)."""
    n = b + c
    if n == 0:
        return 1.0
    tail = sum(math.comb(n, i) for i in range(0, min(b, c) + 1)) / 2 ** n
    return round(min(1.0, 2 * tail), 4)


def percentile(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    return round(s[min(len(s) - 1, max(0, math.ceil(q * len(s)) - 1))], 3)


def load_runs(runs: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in sorted(runs.glob("*/*/trial-*.json"))]


def load_labels(labels: Path, splits: Path | None = None) -> dict[str, dict[str, Any]]:
    """Labels by episode; with a frozen split file, each also carries its split and test subset."""
    out = {}
    for p in sorted(labels.glob("*.json")):
        d = json.loads(p.read_text())
        if "episode_id" not in d:      # coverage.json and other files that sit beside the labels
            continue
        out[d["episode_id"]] = {"service": d["root_cause_service"], "mechanism": d["mechanism"],
                                "family": d.get("family") or d["mechanism"],
                                "affected": d.get("affected_services", [])}
    if splits is not None and splits.exists():
        for ep, s in json.loads(splits.read_text())["episodes"].items():
            if ep in out:
                out[ep].update(split=s["split"], subset=s["subset"])
    return out


def split_groups(label: dict[str, Any]) -> list[str]:
    if "split" not in label:
        return []
    return [label["split"]] + ([f"test/{label['subset']}"] if label["split"] == "test" else [])


SPLIT_ORDER = ("train", "validation", "test", "test/seen", "test/unseen_fault", "test/unseen_family")


def score(run: dict[str, Any], label: dict[str, Any]) -> dict[str, Any]:
    v = run["verdict"]
    ok = (not v["escalate"]) and v["service"] == label["service"]
    return {"service_ok": ok, "mechanism_ok": ok and v["mechanism"] == label["mechanism"],
            "top3_ok": label["service"] in (v.get("ranked") or [v["service"]])[:3],
            "escalated": bool(v["escalate"]) or v["service"] is None}


def grade(runs: list[dict[str, Any]], labels: dict[str, dict[str, Any]]) -> dict[str, Any]:
    by_sys: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in runs:
        if r["episode"] in labels:
            by_sys[r["system"]].append({**r, "score": score(r, labels[r["episode"]])})
    systems = {}
    for name in [s for s in SYSTEMS if s in by_sys] + sorted(set(by_sys) - set(SYSTEMS)):
        rs = by_sys[name]
        n = len(rs)
        k = sum(r["score"]["service_ok"] for r in rs)
        km = sum(r["score"]["mechanism_ok"] for r in rs)
        answered = [r for r in rs if not r["score"]["escalated"]]
        cites = [c for r in rs for c in r["citations"]]
        about = [c for r in rs for c in r["citations"] if c["service"] == r["verdict"]["service"]]
        per_ep: dict[str, list[bool]] = defaultdict(list)
        for r in rs:
            per_ep[r["episode"]].append(r["score"]["service_ok"])
        trials = min(len(v) for v in per_ep.values())
        has_llm = any(r["usage"]["llm_calls"] for r in rs)
        systems[name] = {
            "description": SYSTEMS.get(name, name), "model": next((r["model"] for r in rs if r["model"]), None),
            "runs": n, "episodes": len(per_ep), "trials": trials,
            # trials of one incident are correlated, so the interval counts incidents, not runs
            "service_acc": round(k / n, 3), "service_ci": wilson(k / n * len(per_ep), len(per_ep)),
            "service_mechanism_acc": round(km / n, 3) if has_llm else None,
            "top3_acc": round(sum(r["score"]["top3_ok"] for r in rs) / n, 3),
            "escalation_rate": round(1 - len(answered) / n, 3),
            "selective_acc": round(sum(r["score"]["service_ok"] for r in answered) / len(answered), 3)
            if answered else None,
            f"pass^{trials}": round(sum(all(v) for v in per_ep.values()) / len(per_ep), 3) if trials > 1 else None,
            "evidence_precision": round(sum(c["verified"] for c in cites) / len(cites), 3) if cites else None,
            "citation_relevance": round(len(about) / len(cites), 3) if cites else None,
            "tool_calls": round(sum(r["usage"]["tool_calls"] for r in rs) / n, 1),
            "llm_calls": round(sum(r["usage"]["llm_calls"] for r in rs) / n, 1),
            "input_tokens": round(sum(r["usage"]["input_tokens"] for r in rs) / n),
            "output_tokens": round(sum(r["usage"]["output_tokens"] for r in rs) / n),
            "wall_p50_s": percentile([r["wall_s"] for r in rs], 0.5),
            "wall_p95_s": percentile([r["wall_s"] for r in rs], 0.95),
            "fallbacks": sum(1 for r in rs if r.get("fallback")),
            "by_split": by_split(rs, labels),
        }
    episodes = []
    for ep in sorted({r["episode"] for rs in by_sys.values() for r in rs}):
        lab = labels[ep]
        row: dict[str, Any] = {"episode": ep, "truth": {"service": lab["service"], "mechanism": lab["mechanism"]},
                               "split": "/".join(split_groups(lab)[-1:]) or None, "systems": {}}
        for name, rs in by_sys.items():
            mine = [r for r in rs if r["episode"] == ep]
            if mine:
                r = mine[0]
                row["systems"][name] = {"service": r["verdict"]["service"], "mechanism": r["verdict"]["mechanism"],
                                        "escalate": r["verdict"]["escalate"], "ok": r["score"]["service_ok"],
                                        "mechanism_ok": r["score"]["mechanism_ok"],
                                        "trials_ok": sum(x["score"]["service_ok"] for x in mine),
                                        "trials": len(mine)}
        episodes.append(row)
    # Paired by incident, not by run: trials of one incident are not independent. An incident counts as solved by
    # a system when most of its trials named the right service.
    def solved(name: str) -> dict[str, bool]:
        per: dict[str, list[bool]] = defaultdict(list)
        for r in by_sys[name]:
            per[r["episode"]].append(r["score"]["service_ok"])
        return {e: sum(v) * 2 > len(v) for e, v in per.items()}

    comparisons = []
    names = list(systems)
    for i, a in enumerate(names):
        for b in names[i + 1:]:
            pa, pb = solved(a), solved(b)
            both = sorted(set(pa) & set(pb))
            only_a = sum(pa[x] and not pb[x] for x in both)
            only_b = sum(pb[x] and not pa[x] for x in both)
            comparisons.append({"a": a, "b": b, "incidents": len(both), "only_a": only_a, "only_b": only_b,
                                "mcnemar_p": mcnemar_exact(only_a, only_b)})
    return {"systems": systems, "episodes": episodes, "comparisons": comparisons,
            "labels": {"episodes": len(labels)}}


def by_split(rs: list[dict[str, Any]], labels: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rs:
        for g in split_groups(labels[r["episode"]]):
            groups[g].append(r)
    out = {}
    for g in [x for x in SPLIT_ORDER if x in groups]:
        mine = groups[g]
        eps = {r["episode"] for r in mine}
        acc = sum(r["score"]["service_ok"] for r in mine) / len(mine)
        out[g] = {"incidents": len(eps), "runs": len(mine), "service_acc": round(acc, 3),
                  "service_ci": wilson(acc * len(eps), len(eps))}
    return out


def same_incidents(results: dict[str, Any]) -> dict[str, Any] | None:
    """Every system on the incidents all of them ran, when some ran fewer (a trained model is scored only on
    incidents it never trained on). Their headline rows cannot be compared; these can."""
    names = list(results["systems"])
    shared = [e for e in results["episodes"] if all(n in e["systems"] for n in names)]
    if not shared or len(shared) == len(results["episodes"]):
        return None
    n = len(shared)
    rows = {}
    for name in names:
        mine = [e["systems"][name] for e in shared]
        has_mech = results["systems"][name]["service_mechanism_acc"] is not None
        rows[name] = {"service": sum(m["trials_ok"] / m["trials"] for m in mine) / n,
                      "both": sum(m["mechanism_ok"] for m in mine) / n if has_mech else None}
    return {"incidents": n, "systems": rows}


def markdown(results: dict[str, Any]) -> str:
    rows = ["| System | Service acc. (95% CI) | Service + mechanism | Top-3 | Evidence precision | "
            "Tokens / incident | Wall p50 |", "|---|---|---|---|---|---|---|"]
    for name, s in results["systems"].items():
        lo, hi = s["service_ci"]
        mech = "n/a" if s["service_mechanism_acc"] is None else f"{s['service_mechanism_acc']:.0%}"
        ep = "n/a" if s["evidence_precision"] is None else f"{s['evidence_precision']:.0%}"
        tok = "0" if not s["llm_calls"] else f"{s['input_tokens'] + s['output_tokens']:,}"
        rows.append(f"| {name} {s['description']} | {s['service_acc']:.0%} ({lo:.0%}–{hi:.0%}) | {mech} | "
                    f"{s['top3_acc']:.0%} | {ep} | {tok} | {s['wall_p50_s']} s |")
    n = max((s["episodes"] for s in results["systems"].values()), default=0)
    t = max((s["trials"] for s in results["systems"].values()), default=1)
    text = "\n".join(rows) + f"\n\n{n} incidents, {t} trial(s) each; accuracy is over all runs.\n"
    if same := same_incidents(results):
        text += (f"\nSame incidents for every system ({same['incidents']}; the rows above cover different sets):\n\n"
                 "| System | Service acc. | Service + mechanism |\n|---|---|---|\n")
        for name, r in same["systems"].items():
            both = "n/a" if r["both"] is None else f"{r['both']:.0%}"
            text += f"| {name} | {r['service']:.0%} | {both} |\n"
    groups = [g for g in SPLIT_ORDER if any(g in s.get("by_split", {}) for s in results["systems"].values())]
    if groups:
        head = "| System | " + " | ".join(groups) + " |"
        lines = [head, "|---" * (len(groups) + 1) + "|"]
        for name, s in results["systems"].items():
            cells = []
            for g in groups:
                x = s["by_split"].get(g)
                cells.append("–" if x is None else f"{x['service_acc']:.0%} ({x['incidents']})")
            lines.append(f"| {name} | " + " | ".join(cells) + " |")
        text += "\nService accuracy by split (incidents in brackets):\n\n" + "\n".join(lines) + "\n"
    return text
