"""Build the bench manifest: every episode with sizes and checksums, plus a coverage report."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

from .bundle import sha256


def build_index(root: Path) -> dict[str, Any]:
    episodes = []
    for meta_path in sorted((root / "episodes").glob("*/meta.json")):
        ep = meta_path.parent
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        label_path = root / "labels" / f"{ep.name}.json"
        label = json.loads(label_path.read_text(encoding="utf-8")) if label_path.exists() else {}
        files = {p.name: {"bytes": p.stat().st_size, "sha256": sha256(p)} for p in sorted(ep.iterdir())}
        episodes.append({
            "episode_id": ep.name, "status": meta.get("status"), "wave": meta.get("wave"),
            # An export error (Jaeger answering one query with a 500, say) leaves a hole in one signal, not a
            # wrong answer: the episode stays usable, the same set the splits and the eval use, and is counted
            # as partial so the card can say so. meta.json lists what is missing.
            "usable": meta.get("status") == "completed",
            "export_errors": len(meta.get("export_errors", [])),
            "bytes": sum(f["bytes"] for f in files.values()), "files": files,
            # coverage only: these come from the sealed labels and stay out of the public manifest
            "_flag": label.get("flag"), "_family": label.get("family"),
        })
    usable = [e for e in episodes if e["usable"]]
    coverage = {
        "episodes": len(episodes), "usable": len(usable),
        "usable_partial": sum(1 for e in usable if e["export_errors"]),
        "by_status": dict(Counter(e["status"] for e in episodes)),
        "usable_by_family": dict(sorted(Counter(e["_family"] for e in usable).items())),
        "usable_by_flag": dict(sorted(Counter(e["_flag"] for e in usable).items())),
        "total_mb": round(sum(e["bytes"] for e in episodes) / 1e6, 1),
        "max_episode_mb": round(max((e["bytes"] for e in episodes), default=0) / 1e6, 1),
    }
    public = [{k: v for k, v in e.items() if not k.startswith("_")} for e in episodes]
    return {"manifest": {"episodes": public}, "coverage": coverage}


def write_index(root: Path) -> dict[str, Any]:
    idx = build_index(root)
    (root / "manifest.json").write_text(json.dumps(idx["manifest"], indent=2) + "\n", encoding="utf-8")
    # coverage names flags and families, so it sits with the labels, not in the agent-visible tree
    (root / "labels").mkdir(parents=True, exist_ok=True)
    (root / "labels" / "coverage.json").write_text(json.dumps(idx["coverage"], indent=2) + "\n", encoding="utf-8")
    return idx
