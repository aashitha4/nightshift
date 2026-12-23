"""The Hugging Face dataset card for NightShift-Bench, rendered from the manifest, the public splits and the catalog.

It describes the bundle repo, which an agent may read, so it says which failure families exist but never which
episode has which one.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

from ..chaos.catalog import Catalog

REPO_URL = "https://github.com/aashitha4/nightshift"


def _size_category(n: int) -> str:
    return "n<1K" if n < 1000 else "1K<n<10K"


def render(manifest: dict[str, Any], public_splits: dict[str, Any], version: str, catalog: Catalog) -> str:
    eps = manifest["episodes"]
    usable = [e for e in eps if e["usable"]]
    partial = sum(1 for e in usable if e.get("export_errors"))
    partial_note = (f"; {partial} of them miss part of one signal (listed under `export_errors` in their meta.json)"
                    if partial else "")
    split_of = public_splits["episodes"]
    counts = Counter(split_of.get(e["episode_id"], "unsplit") for e in usable)
    waves = sorted({e["wave"] for e in eps if e.get("wave") is not None})
    mb = sum(e["bytes"] for e in eps) / 1e6
    families = Counter(f.mechanism for f in catalog if f.usable and f.bench_variants)
    kinds = Counter(f.kind for f in catalog if f.usable and f.bench_variants)
    fault_line = (f"{sum(kinds.values())}: {kinds.get('flag', 0)} feature flags of the demo, "
                  f"{kinds.get('chaos', 0)} Chaos Mesh experiments")
    fam_rows = "\n".join(f"| `{m}` | {n} |" for m, n in sorted(families.items()))
    split_rows = "\n".join(f"| {s} | {counts.get(s, 0)} |" for s in ("train", "validation", "test"))
    return f"""---
pretty_name: NightShift-Bench
license: cc-by-4.0
language: [en]
size_categories: [{_size_category(len(usable))}]
task_categories: [other]
tags: [sre, incident-response, root-cause-analysis, observability, opentelemetry, agents, benchmark]
---

# NightShift-Bench {version}

Real microservice incidents for evaluating on-call agents. Each episode is one fault injected into the
[OpenTelemetry Astronomy Shop](https://opentelemetry.io/docs/demo/) on a throwaway Kubernetes cluster, recorded
while the system was broken: metrics, traces, logs, Kubernetes events, the service graph and the alert that fired.
The answer (which service, which failure mechanism) is kept in a separate, sealed labels repository.

Built and documented in [{REPO_URL}]({REPO_URL}); the full datasheet is
[docs/DATASHEET.md]({REPO_URL}/blob/main/docs/DATASHEET.md).

## Contents

| | |
|---|---|
| Episodes | {len(eps)} bundles, {len(usable)} usable (the fault was seen and an alert fired){partial_note} |
| Waves | {", ".join(str(w) for w in waves) or "none"} |
| Size | {mb:.0f} MB |
| Faults in the catalog | {fault_line} |

```
episodes/<id>/  meta.json  alert.json  metrics.parquet  traces.parquet  logs.parquet  events.jsonl  topology.json
manifest.json   sizes and sha256 of every file
splits.json     episode -> train / validation / test (frozen)
```

## Splits

| Split | Usable episodes |
|---|---|
{split_rows}

The test split holds out whole failure families and, in the largest families, whole faults, so it measures
generalization to failures the agent has not trained on. Which episodes belong to which test subset is sealed with
the labels. Splits are a pure function of the episode ids and a published salt, and never change once assigned.

## Failure families

| Family | Faults |
|---|---|
{fam_rows}

## Using it

The bundles are read through obs-mcp, NightShift's MCP server, or directly with any Parquet reader. Grading needs
the labels repository. `nightshift eval run` and `nightshift eval grade` reproduce the published results.

## Leakage guards

No bundle names a fault or the injection mechanism: flag names are redacted, telemetry of the flag provider and of
Chaos Mesh is dropped, configuration changes appear as opaque events, and experiments run in a namespace that is
not recorded. A CI test scans every bundle and tool answer for leaks.

## Limitations

Labels are hidden from the agent while it runs, not secret: the wave plans and recording logs in the public code
repository name each episode's fault, for reproducibility. One system (the demo), one cluster size, synthetic load.
See the datasheet for the rest.
"""
