"""Frozen dataset splits: train, validation and a test set with two generalization subsets.

    test / unseen_family   every episode of a held-out failure family (the agent never trains on one)
    test / unseen_fault    every episode of one held-out fault in each family with three or more faults (a family
                           with two would lose half its faults)
    test / seen            10% of the remaining episodes, picked by a salted hash of the episode id
    validation, train      10% and the rest, the same way

Every choice is a pure function of the salt and the ids, so anyone can recompute it. Once written, the split file
is frozen: an episode keeps its split forever, and later episodes are added by the same rule. The held-out faults
are chosen from the fault catalog (not from whichever faults happen to be recorded first), then fixed in the file.

Two files come out. splits.json (episode -> split) can ship with the bundles. splits-labels.json adds the subset,
which says something about the answer (an unseen-family episode is one of three families), so it stays sealed with
the labels.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

VERSION = "v1"
SALT = "nightshift-splits-v1"
# Two of the three Chaos Mesh families: injected by a different mechanism than every flag, never seen in training.
UNSEEN_FAMILIES = ("packet_loss", "memory_pressure")
MIN_FAULTS_FOR_UNSEEN_FAULT = 3
SHARES = {"test": 0.10, "validation": 0.10}      # of seen-fault episodes; the rest is train
SPLITS = ("train", "validation", "test")


class SplitError(ValueError):
    pass


def _u(*parts: str) -> float:
    """A stable number in [0, 1) from the salt and the parts."""
    h = hashlib.sha256("\x1f".join((SALT, *parts)).encode()).digest()
    return int.from_bytes(h[:8], "big") / 2**64


def pick_unseen_faults(faults_by_family: dict[str, set[str]], already: dict[str, str]) -> dict[str, str]:
    """family -> held-out fault, for seen families with enough faults. Earlier picks are kept."""
    out = dict(already)
    for family, faults in sorted(faults_by_family.items()):
        if family in UNSEEN_FAMILIES or family in out or len(faults) < MIN_FAULTS_FOR_UNSEEN_FAULT:
            continue
        out[family] = min(faults, key=lambda f: _u("fault", family, f))
    return out


def assign(episode_id: str, fault: str, family: str, unseen_faults: dict[str, str]) -> tuple[str, str]:
    """(split, subset) for one episode."""
    if family in UNSEEN_FAMILIES:
        return "test", "unseen_family"
    if unseen_faults.get(family) == fault:
        return "test", "unseen_fault"
    u = _u("episode", episode_id)
    if u < SHARES["test"]:
        return "test", "seen"
    if u < SHARES["test"] + SHARES["validation"]:
        return "validation", "seen"
    return "train", "seen"


def load_labels(labels_dir: Path, usable: set[str] | None = None) -> dict[str, dict[str, Any]]:
    out = {}
    for p in sorted(Path(labels_dir).glob("*.json")):
        if p.name in {"coverage.json", "splits-labels.json"}:
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        ep = d.get("episode_id") or p.stem
        if usable is not None and ep not in usable:
            continue
        out[ep] = {"fault": d["flag"], "family": d.get("family") or d["mechanism"]}
    return out


def build(labels: dict[str, dict[str, Any]], frozen: dict[str, Any] | None = None,
          catalog: dict[str, set[str]] | None = None) -> dict[str, Any]:
    """The split document. `frozen` is the previous one: its assignments and picks never change. `catalog` is
    family -> faults from the fault catalog, so held-out faults don't depend on what was recorded first."""
    frozen = frozen or {}
    if frozen and frozen.get("version") != VERSION:
        raise SplitError(f"frozen splits are {frozen.get('version')}, this code writes {VERSION}")
    faults_by_family: dict[str, set[str]] = defaultdict(set)
    for family, faults in (catalog or {}).items():
        faults_by_family[family] |= set(faults)
    for v in labels.values():
        faults_by_family[v["family"]].add(v["fault"])
    unseen_faults = pick_unseen_faults(faults_by_family, frozen.get("unseen_faults", {}))
    episodes: dict[str, dict[str, str]] = dict(frozen.get("episodes", {}))
    for ep, v in sorted(labels.items()):
        split, subset = assign(ep, v["fault"], v["family"], unseen_faults)
        if ep in episodes and (episodes[ep]["split"], episodes[ep]["subset"]) != (split, subset):
            raise SplitError(f"{ep} was frozen as {episodes[ep]} but the rule now says {split}/{subset}; "
                             "a label changed after the split was frozen")
        episodes[ep] = {"split": split, "subset": subset}
    return {"version": VERSION, "salt": SALT, "unseen_families": list(UNSEEN_FAMILIES),
            "unseen_faults": dict(sorted(unseen_faults.items())), "shares": SHARES,
            "episodes": dict(sorted(episodes.items())), "counts": counts(episodes)}


def counts(episodes: dict[str, dict[str, str]]) -> dict[str, int]:
    c = Counter(e["split"] for e in episodes.values())
    c.update(f"test/{e['subset']}" for e in episodes.values() if e["split"] == "test")
    return {k: c[k] for k in (*SPLITS, "test/seen", "test/unseen_fault", "test/unseen_family")}


def public(doc: dict[str, Any]) -> dict[str, Any]:
    """The agent-safe view: episode -> split, nothing about families or faults."""
    eps = {ep: e["split"] for ep, e in doc["episodes"].items()}
    return {"version": doc["version"], "episodes": eps,
            "counts": {s: sum(v == s for v in eps.values()) for s in SPLITS}}


def write(doc: dict[str, Any], sealed_path: Path, public_path: Path | None = None) -> None:
    for path, data in ((sealed_path, doc), (public_path, public(doc) if public_path else None)):
        if path is None:
            continue
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_bytes((json.dumps(data, indent=1) + "\n").encode())


def load(path: Path) -> dict[str, Any] | None:
    p = Path(path)
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None
