"""Rejection sampling: a 30B teacher works each training incident several times as the full agent, and only the
answers that match the sealed label and cite real evidence become training examples for the 4B student.

  sample   the teacher runs the unchanged agent graph, so every prompt is exactly what the student will see.
           Training incidents it never solves get a second pass in which it is told the answer and asked to argue
           it from the facts; those runs are marked, capped, and must still cite evidence about the right service.
  build    check every run again, cap accepted runs per incident, and write prompt/completion pairs. The stated
           confidence is replaced by how often the teacher got that incident right, because accepted answers are
           all correct and would otherwise teach the student to be certain every time.
"""

from __future__ import annotations

import json
import re
import threading
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from ..agent.graph import SYSTEM
from ..agent.toolbox import LocalToolbox
from ..eval.runner import episodes, run_one
from ..evidence import Signer

SPLITS = ("train", "validation")
TEACHER = "B3"
MENTIONS_HINT = re.compile(r"\b(hint|hinted|reviewer|post-?mortem|was told|were told|given answer|known answer|"
                           r"confirmed (?:root )?cause)\b", re.I)


class LeakError(RuntimeError):
    """Something outside the train and validation splits was about to enter the training data."""


def dumps(x: Any) -> str:
    return json.dumps(x, ensure_ascii=False)


def split_episodes(splits: dict[str, Any], wanted: Iterable[str] = SPLITS) -> list[str]:
    wanted = tuple(wanted)
    if not set(wanted) <= set(SPLITS):
        raise LeakError(f"only {' and '.join(SPLITS)} may be used for training, not {', '.join(wanted)}")
    return sorted(e for e, s in splits["episodes"].items() if s["split"] in wanted)


def guard(names: Iterable[str], splits: dict[str, Any]) -> None:
    allowed = set(split_episodes(splits))
    if bad := sorted(set(names) - allowed):
        raise LeakError(f"{len(bad)} incident(s) are not in the train or validation split: {', '.join(bad[:5])}")


def shard(names: list[str], k: int, of: int, limit: int = 0) -> list[str]:
    """Every of-th incident, so each shard gets a mix of faults; limit first thins the whole list evenly."""
    if limit:
        names = names[::max(1, len(names) // limit)][:limit]
    return names[k::of]


def load_labels(folder: Path, splits: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The labels in a folder. A test incident stops everything before any label is opened."""
    paths = sorted(folder.glob("w*.json"))
    guard([p.stem for p in paths], splits)
    out = {}
    for p in paths:
        d = json.loads(p.read_text(encoding="utf-8"))
        out[p.stem] = {"service": d["root_cause_service"], "mechanism": d["mechanism"],
                       "split": splits["episodes"][p.stem]["split"]}
    return out


# ---------------------------------------------------------------- sample
class CachedToolbox:
    """The tools answer the same question about a frozen incident the same way, so ask once per incident."""

    def __init__(self, inner: LocalToolbox):
        self.inner, self.seen, self.lock = inner, {}, threading.Lock()

    def call(self, tool: str, **args: Any) -> Any:
        key = dumps([tool, sorted(args.items())])
        with self.lock:
            if key not in self.seen:
                self.seen[key] = dumps(self.inner.call(tool, **args))
        return json.loads(self.seen[key])


class HintedModel:
    """Tells the teacher the answer. The agent records its own prompt, so the hint never reaches the student."""

    def __init__(self, inner: Any, service: str, mechanism: str):
        self.inner, self.name = inner, inner.name
        self.note = (f"\n\nFOR THIS EXERCISE: the root cause is {service} / {mechanism}. Give that answer (as the "
                     "first hypothesis, or as the decision) and argue it only from the facts above, as if you had "
                     "worked it out yourself. Cite ids of facts about that service. Do not say "
                     "that you were given the answer.")

    def complete(self, messages: list[dict[str, str]], **kw: Any) -> Any:
        last = {**messages[-1], "content": messages[-1]["content"] + self.note}
        return self.inner.complete([*messages[:-1], last], **kw)


def right(run: dict[str, Any], label: dict[str, Any]) -> bool:
    v = run["verdict"]
    return not run["fallback"] and not v["escalate"] and v["service"] == label["service"]


def problem(run: dict[str, Any], label: dict[str, Any]) -> str | None:
    """Why this run may not be used for training, or None."""
    if run["fallback"] or len(run["llm_calls"]) < 2:
        return "incomplete"
    if not right(run, label):
        return "wrong service"
    if run["verdict"]["mechanism"] != label["mechanism"]:
        return "wrong mechanism"
    if not run["citations"] or not all(c["verified"] for c in run["citations"]):
        return "unverified evidence"
    # a caller's slow or failing call to the service counts: for a broken network path it is the best evidence
    name = re.compile(rf"(?<![\w-]){re.escape(label['service'])}(?![\w-])")
    if not any(c["service"] == label["service"] or name.search(c["claim"] or "") for c in run["citations"]):
        return "no evidence about the service"
    if run.get("hinted") and any(MENTIONS_HINT.search(c["output"]) for c in run["llm_calls"]):
        return "mentions the hint"
    return None


def sample(bundles: Path, labels: dict[str, dict[str, Any]], out: Path, factory: Callable[[int], Any], *,
           samples: int = 8, hinted: int = 2, workers: int = 1, deadline_s: float = 8 * 3600,
           log: Callable[[str], None] = print) -> dict[str, int]:
    """Runs are stored as they finish and skipped when already there. One worker owns an incident at a time."""
    tenants = episodes(bundles)
    if missing := sorted(set(labels) - set(tenants)):
        raise FileNotFoundError(f"no bundle for {', '.join(missing[:5])}")
    signer, stop_at = Signer(), time.monotonic() + deadline_s
    count: Counter[str] = Counter()

    def one(episode: str) -> None:
        label = labels[episode]
        box = CachedToolbox(LocalToolbox(tenants[episode], signer, f"replay:{episode}"))

        def go(k: int, model: Any, hint: bool) -> dict[str, Any] | None:
            path = out / episode / f"{'hinted' if hint else 'trial'}-{k}.json"
            if path.exists():
                return json.loads(path.read_text(encoding="utf-8"))
            if time.monotonic() > stop_at:
                count["skipped, out of time"] += 1
                return None
            run = {**run_one(TEACHER, episode, k, box, signer, model_factory=lambda _: model), "hinted": hint}
            run.pop("spans")
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(dumps(run), encoding="utf-8")
            tmp.replace(path)
            count["hinted" if hint else "plain"] += 1
            return run

        runs = [r for k in range(1, samples + 1) if (r := go(k, factory(k), False))]
        good = sum(problem(r, label) is None for r in runs)
        if not good and len(runs) == samples and label["split"] == "train":
            for k in range(1, hinted + 1):
                go(k, HintedModel(factory(100 + k), label["service"], label["mechanism"]), True)
        log(f"{episode}: {good}/{len(runs)} accepted, {sum(right(r, label) for r in runs)} right service")

    with ThreadPoolExecutor(workers) as pool:
        for f in [pool.submit(one, e) for e in sorted(labels)]:
            f.result()
    return dict(count)


# ---------------------------------------------------------------- build
def confidence(hits: int, n: int) -> int:
    """The teacher's hit rate on this incident, smoothed so that 8 of 8 says 90 and 0 of 8 says 10."""
    return round(100 * (hits + 1) / (n + 2) / 5) * 5


def whole(text: str) -> str:
    """Text up to its last finished sentence. The schema's length limit cuts long answers off mid-word, and a student
    trained on those would learn to stop mid-word too. Text without one finished sentence is left alone."""
    ends = [m.end() for m in re.finditer(r"[.!?][\"')\]]*(?=\s|$)", text)]
    return text[:ends[-1]] if ends else text


def finished(answer: Any) -> Any:
    if isinstance(answer, dict):
        return {k: whole(v) if k == "reasoning" and isinstance(v, str) else finished(v) for k, v in answer.items()}
    return [finished(v) for v in answer] if isinstance(answer, list) else answer


def pairs(run: dict[str, Any], label: dict[str, Any], stated: int) -> list[dict[str, Any]]:
    """The model calls of one accepted run as prompt/completion pairs, in the student's own output format."""
    out = []
    for c in run["llm_calls"]:
        answer = finished(json.loads(c["output"]))
        if c["step"] == "hypotheses" and answer["hypotheses"][0]["service"] != label["service"]:
            continue                                # the run recovered later; do not teach the wrong first guess
        if c["step"] == "verdict":
            answer["confidence"] = stated
        out.append({"episode": run["episode"], "step": c["step"], "hinted": bool(run.get("hinted")),
                    "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": c["prompt"]}],
                    "completion": dumps(answer)})
    return out


def build(runs: Path, labels: dict[str, dict[str, Any]], splits: dict[str, Any], out: Path, *, cap: int = 3,
          use_hinted: bool = True) -> dict[str, Any]:
    """Write train.jsonl and validation.jsonl, and return what was kept, what was refused and why."""
    stored: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for p in sorted(runs.glob("*/*.json")):
        run = json.loads(p.read_text(encoding="utf-8"))
        stored[run["episode"]].append(run)
    guard(stored, splits)
    rows: dict[str, list[dict[str, Any]]] = {s: [] for s in SPLITS}
    refused: Counter[str] = Counter()
    per: dict[str, dict[str, Any]] = {}
    for episode, rs in sorted(stored.items()):
        label, split = labels[episode], splits["episodes"][episode]["split"]
        plain = [r for r in rs if not r.get("hinted")]
        hits = sum(right(r, label) for r in plain)
        kept: list[dict[str, Any]] = []
        seen: set[str] = set()
        for r in plain + ([r for r in rs if r.get("hinted")] if use_hinted and split == "train" else []):
            why = problem(r, label)
            answer = r["llm_calls"][-1]["output"] if r["llm_calls"] else ""
            if why is None and answer in seen:
                why = "duplicate"
            if why is None and r.get("hinted") and kept:
                why = "hint not needed"
            if why is None and len(kept) >= cap:
                why = "over the cap"
            if why:
                refused[why] += 1
                continue
            seen.add(answer)
            kept.append(r)
        for r in kept:
            rows[split] += pairs(r, label, confidence(hits, len(plain)))
        per[episode] = {"split": split, "mechanism": label["mechanism"], "runs": len(plain), "right_service": hits,
                        "right_mechanism": sum(right(r, label) and r["verdict"]["mechanism"] == label["mechanism"]
                                               for r in plain),
                        "kept": len(kept), "hinted": sum(bool(r.get("hinted")) for r in kept)}
    out.mkdir(parents=True, exist_ok=True)
    for split, rs in rows.items():
        (out / f"{split}.jsonl").write_text("".join(dumps(r) + "\n" for r in rs), encoding="utf-8")
    stats = {"examples": {s: len(r) for s, r in rows.items()}, "refused": dict(refused), "episodes": per}
    (out / "stats.json").write_text(json.dumps(stats, indent=1), encoding="utf-8")
    return stats


def markdown(stats: dict[str, Any]) -> str:
    """The teacher's score per failure type on training incidents, and how much of it became training data."""
    by: dict[str, Counter[str]] = defaultdict(Counter)
    for e in stats["episodes"].values():
        if e["split"] == "train":
            row = by[e["mechanism"]]
            row.update(incidents=1, runs=e["runs"], service=e["right_service"], both=e["right_mechanism"],
                       kept=e["kept"], hinted=e["hinted"], covered=int(e["kept"] > 0))
    lines = ["| Failure type | Incidents | Teacher runs | Right service | Right service and type | Runs kept "
             "| of them hinted | Incidents covered |", "|---|---|---|---|---|---|---|---|"]
    total: Counter[str] = Counter()
    for name, r in sorted(by.items(), key=lambda kv: -kv[1]["incidents"]) + [("**all**", total)]:
        if r is not total:
            total.update(r)
        lines.append(f"| {name} | {r['incidents']} | {r['runs']} | {r['service']} | {r['both']} | {r['kept']} "
                     f"| {r['hinted']} | {r['covered']} |")
    ex = stats["examples"]
    return "\n".join([*lines, "", f"{ex['train']} training examples, {ex['validation']} validation examples. Refused: "
                      + (", ".join(f"{k} {v}" for k, v in sorted(stats["refused"].items(), key=lambda kv: -kv[1]))
                         or "none") + "."])
