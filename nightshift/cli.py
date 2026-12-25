"""`nightshift` command line: `chaos` (fault injection), `bench` (recording), `mcp` (obs-mcp), `eval` (the agent
and baselines), `loop` (the live closed loop) and `resilience` (the agent under failures)."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
from pathlib import Path
from typing import Any

import yaml

from .chaos.backends import (
    BackendError,
    DockerRestarter,
    FileFlagStore,
    KubectlChaosMesh,
    KubectlFlagStore,
    KubectlPodWatcher,
    KubectlRestarter,
    OfrepVerifier,
)
from .chaos.catalog import Catalog
from .chaos.flags import FlagError, active_faults, config_hash, parse_flag_spec
from .chaos.groundtruth import GroundTruthLog
from .chaos.health import PrometheusHealthChecker, SloConfig
from .chaos.orchestrator import Orchestrator, OrchestratorError, Settings

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENVS = REPO_ROOT / "infra" / "envs.yaml"
DEFAULT_LABELS = REPO_ROOT / "bench" / "labels" / "ground_truth.jsonl"
DEFAULT_PLANS = REPO_ROOT / "bench" / "plans"

# Default cycle: five faults, five different mechanisms, all visible within a couple of minutes.
DEFAULT_CYCLE = [
    "adFailure",                      # error injection
    "paymentFailure:50%",             # partial error injection
    "productCatalogLockContention",   # database lock contention
    "kafkaQueueProblems:3sec",        # queue backlog
    "imageSlowLoad:5sec",             # latency injection at the proxy
]


def load_env(envs_path: Path, name: str) -> dict[str, Any]:
    envs = yaml.safe_load(envs_path.read_text(encoding="utf-8"))["envs"]
    if name not in envs:
        raise SystemExit(f"unknown env {name!r}; defined in {envs_path}: {', '.join(envs)}")
    env = dict(envs[name])
    env["name"] = name
    return env


def build(args: argparse.Namespace) -> Orchestrator:
    env = load_env(args.envs, args.env)
    catalog = Catalog.load()
    if env["kind"] == "kubernetes":
        store = KubectlFlagStore(namespace=env["namespace"], context=env.get("kube_context"))
        restarter = KubectlRestarter(namespace=env["namespace"], context=env.get("kube_context"))
        pods = KubectlPodWatcher(namespace=env["namespace"], context=env.get("kube_context"))
        chaos = KubectlChaosMesh(target_namespace=env["namespace"], context=env.get("kube_context"))
    else:
        flag_file = Path(args.flag_file or env["flag_file"])
        if not flag_file.is_absolute():
            flag_file = (args.envs.parent.parent / flag_file).resolve()
        store, restarter, pods, chaos = FileFlagStore(flag_file), DockerRestarter(), None, None
    verifier = None if args.no_verify else OfrepVerifier(env["ofrep_url"])
    health = None if args.skip_health else PrometheusHealthChecker(env["prom_url"], SloConfig.load(args.slo))
    settings = Settings(env=env["name"], is_kubernetes=env["kind"] == "kubernetes",
                        recovery_timeout_s=args.recovery_timeout, allow_multi=args.allow_multi,
                        no_effect_retries=getattr(args, "retries", 1))
    return Orchestrator(store, catalog, GroundTruthLog(args.labels), verifier=verifier, health=health,
                        restarter=restarter, settings=settings, pods=pods, chaos=chaos)


# --------------------------------------------------------------------------- commands


def cmd_list(args: argparse.Namespace) -> int:
    catalog = Catalog.load()
    print(f"{'flag':32} {'mechanism':24} {'root cause':16} variants")
    for f in catalog:
        mark = "" if f.usable else "  (not usable)"
        extra = " [k8s only]" if f.k8s_only else ""
        extra += " [restart on revert]" if f.revert_requires_restart else ""
        print(f"{f.flag:32} {f.mechanism:24} {f.root_cause_service:16} {','.join(f.bench_variants)}{mark}{extra}")
    return 0


def cmd_validate(args: argparse.Namespace) -> int:
    catalog = Catalog.load()
    config = json.loads(Path(args.flag_config).read_text(encoding="utf-8")) if args.flag_config else \
        build(args).store.read()
    problems = catalog.validate_against(config)
    for p in problems:
        print(f"✗ {p}")
    print("✓ catalog matches flag config" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


def cmd_status(args: argparse.Namespace) -> int:
    orch = build(args)
    config = orch.store.read()
    active = active_faults(config, orch.catalog)
    print(f"store:  {orch.store.describe()}")
    print(f"hash:   {config_hash(config)}")
    print(f"active: {active or 'none'}")
    if orch.verifier:
        for flag, variant in active.items():
            served = orch.verifier.evaluate(flag, orch.catalog.get(flag).verify_context)
            print(f"  flagd serves {flag}={served} (file says {variant})")
    return 0


def cmd_health(args: argparse.Namespace) -> int:
    orch = build(args)
    report = orch.check_health()
    if report is None:
        print("health checks disabled (--skip-health)")
        return 0
    print(f"{'service':18} {'error ratio':>12} {'p95 ms':>9}  status")
    for s in report.services:
        err = "—" if s.error_ratio is None else f"{s.error_ratio:.4f}"
        p95 = "—" if s.p95_ms is None else f"{s.p95_ms:.0f}"
        print(f"{s.service:18} {err:>12} {p95:>9}  {'ok' if s.ok else '; '.join(s.problems)}")
    print("\nbaseline: " + ("CLEAN" if report.ok else "NOT CLEAN"))
    return 0 if report.ok else 1


def cmd_inject(args: argparse.Namespace) -> int:
    orch = build(args)
    fault, variant = parse_flag_spec(args.flag, orch.catalog)
    if not args.force:
        orch.preflight()
    before, after = orch.inject(fault, variant)
    print(f"injected {fault.flag}={variant} ({before} -> {after}). This is NOT recorded as a bench episode;")
    print("use `nightshift chaos cycle` for recorded episodes. Revert with `nightshift chaos revert --all`.")
    return 0


def cmd_revert(args: argparse.Namespace) -> int:
    orch = build(args)
    if args.all or not args.flag:
        reverted = orch.revert_all()
        print(f"reverted: {reverted or 'nothing was active'}")
    else:
        fault, _ = parse_flag_spec(args.flag, orch.catalog)
        orch.revert(fault)
        print(f"reverted {fault.flag}")
    return 0


def cmd_cycle(args: argparse.Namespace) -> int:
    orch = build(args)
    raw = args.flags.split(",") if args.flags else DEFAULT_CYCLE
    specs = [parse_flag_spec(s, orch.catalog) for s in raw]
    print(f"cycle: {len(specs)} episodes, hold {args.hold:.0f}s each, env {args.env}, labels -> {args.labels}")
    result = orch.cycle(specs, hold_s=args.hold)
    print("\nsummary")
    for r in result.records:
        rec_s = f"{r.recovery_seconds:.0f}s" if r.recovery_seconds is not None else "—"
        seen = {True: "visible", False: "NOT VISIBLE", None: "—"}[r.impact_visible]
        print(f"  {r.episode_id}  {r.flag}={r.variant:6}  {r.status:14} recovery {rec_s:6} impact {seen}")
    if result.stopped_early:
        print(f"\n✗ stopped early: {result.reason}")
    else:
        print(f"\n✓ {len(result.records)} episodes for {len(specs)} faults, all reverted and back to a clean baseline")
        if any(r.impact_visible is not None for r in result.records):
            seen = {r.flag for r in result.records if r.impact_visible}
            print(f"  impact seen (usable for the bench): {len(seen)}/{len(specs)} faults")
        else:
            print("  impact not measured (no health checker)")
    hidden = sorted({r.flag for r in result.records if r.status == "no_effect"} - {r.flag for r in result.usable})
    if hidden:
        print(f"! no SLO impact seen on any attempt: {', '.join(hidden)} (not usable as bench samples)")
    return 0 if result.ok else 1


def cmd_labels(args: argparse.Namespace) -> int:
    print(json.dumps(GroundTruthLog(args.labels).summary(), indent=2))
    return 0


# --------------------------------------------------------------------------- bench


def _plan(args: argparse.Namespace, *, use_frozen: bool = True):
    """The wave's frozen plan if there is one (see bench/plan.py), else one computed from the catalog."""
    from .bench.plan import frozen_path, load_frozen, plan_wave
    path = frozen_path(args.plans, args.wave)
    if use_frozen and path.exists():
        if args.seed is not None or args.hold or args.flags:
            raise SystemExit(f"wave {args.wave} is frozen in {path}; --seed/--hold/--flags can't change it")
        items = load_frozen(path)
        if args.size != len(items):
            raise SystemExit(f"wave {args.wave} is frozen with {len(items)} items ({path}), not --size {args.size}")
        print(f"plan: frozen {path.name} ({len(items)} items)", file=sys.stderr)
        return items
    hold = (args.hold, args.hold) if args.hold else (300, 480)
    flags = args.flags.split(",") if args.flags else None
    return plan_wave(Catalog.load(), args.wave, args.size, seed=args.seed, hold_range_s=hold, flags=flags)


def _git_head() -> str | None:
    import subprocess
    proc = subprocess.run(["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"], capture_output=True,
                          text=True, check=False)
    return proc.stdout.strip() or None


def cmd_bench_plan(args: argparse.Namespace) -> int:
    from .bench.plan import freeze, frozen_path, shard
    if args.freeze:
        path = frozen_path(args.plans, args.wave)
        if path.exists() and not args.force:
            raise SystemExit(f"{path} exists; a recorded wave must not change (pass --force to overwrite)")
        items = _plan(args, use_frozen=False)
        freeze(items, path, wave=args.wave, seed=args.seed, catalog_commit=_git_head())
        print(f"froze wave {args.wave}: {len(items)} items -> {path}. Commit it before recording.")
        return 0
    items = _plan(args)
    if args.shard is not None:
        items = shard(items, args.shard, args.of)
    for it in items:
        print(f"{it.episode_id}  {it.flag}={it.variant}  hold {it.hold_s}s")
    print(f"{len(items)} items")
    return 0


def cmd_bench_record(args: argparse.Namespace) -> int:
    from .bench.exporters import JaegerExporter, K8sExporter, PrometheusExporter
    from .bench.plan import shard
    from .bench.recorder import Recorder, RecorderSettings
    from .bench.sink import HubSink, LocalSink

    orch = build(args)
    orch.s.hold_poll_s, orch.s.no_effect_retries = args.poll, 0  # the recorder does its own retries
    # A recording run should ride out the previous episode's aftermath rather than stop (wave 1: a restart's
    # errors reached the 5m window after the recovery check passed, and the next preflight ended the shard).
    orch.s.settle_timeout_s, orch.s.recovery_clean_checks, orch.s.restart_settle_s = 900.0, 3, 120.0
    env = load_env(args.envs, args.env)
    from .bench.plan import frozen_path
    if not frozen_path(args.plans, args.wave).exists():
        print(f"! wave {args.wave} has no frozen plan: a later catalog change would re-shuffle it under a resume. "
              f"Run `nightshift bench plan --wave {args.wave} --size {args.size} --freeze` and commit the file.")
    items = shard(_plan(args), args.shard, args.of)
    out = Path(args.out)
    token, repo = os.environ.get("HF_TOKEN"), args.hf_repo or os.environ.get("NIGHTSHIFT_HF_REPO")
    if repo and token:
        sink = HubSink(out, repo, token)
        print(f"publishing to hf://datasets/{sink.repo} (labels: {sink.labels_repo}, both private)")
    else:
        sink = LocalSink(out)
        print(f"writing to {out} only" + (" (HF_TOKEN not set)" if repo else ""))
    k8s = K8sExporter(env["namespace"], env.get("kube_context")) if env["kind"] == "kubernetes" else None
    settings = RecorderSettings(wave=args.wave, baseline_s=args.baseline_s, retries=args.retries,
                                deadline_s=args.deadline_min * 60 if args.deadline_min else None,
                                extra_meta={"shard": args.shard, "of": args.of})
    rec = Recorder(orch, orch.catalog, out, settings, prom=PrometheusExporter(env["prom_url"]),
                   jaeger=JaegerExporter(env.get("jaeger_url") or env["ui_url"]), k8s=k8s, sink=sink)
    summary = rec.record(items)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"summary-wave{args.wave:02d}-shard{args.shard:02d}.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print("\nshard summary")
    for r in summary["recorded"]:
        print(f"  {r['item']}  {r['final_status']:10}  attempts {len(r['attempts'])}")
    if summary["stopped"]:
        print(f"stopped: {summary['stopped']} ({len(summary['left'])} items left for the next run)")
    ok = summary["stopped"] is None or summary["stopped"].startswith("deadline")
    return 0 if ok else 1


def cmd_bench_push(args: argparse.Namespace) -> int:
    from .bench.sink import HubSink
    token, repo = os.environ.get("HF_TOKEN"), args.hf_repo or os.environ.get("NIGHTSHIFT_HF_REPO")
    if not (token and repo):
        print("✗ needs HF_TOKEN and a repo (--hf-repo or NIGHTSHIFT_HF_REPO)", file=sys.stderr)
        return 2
    sink = HubSink(Path(args.out), repo, token)
    counts = sink.push_existing(Path(args.out))
    print(f"pushed to hf://datasets/{sink.repo}: {counts['episodes']} episodes, {counts['markers']} progress markers; "
          f"{counts['labels']} labels to {sink.labels_repo}")
    held = sink.verify()
    print(f"on the Hub now: {held['episodes']} bundles, {held['markers']} progress markers, {held['labels']} labels; "
          f"{'both private' if held['private'] else 'NOT ALL PRIVATE'}")
    ok = held["private"] and held["episodes"] >= counts["episodes"] and held["labels"] >= counts["labels"]
    return 0 if ok else 1


def cmd_bench_pull(args: argparse.Namespace) -> int:
    """Download one wave's bundles (or, separately, its labels) from the private Hugging Face repos."""
    from huggingface_hub import HfApi, snapshot_download

    from .bench.sink import resolve_repo
    token, repo = os.environ.get("HF_TOKEN"), args.hf_repo or os.environ.get("NIGHTSHIFT_HF_REPO")
    if not (token and repo):
        print("✗ needs HF_TOKEN and a repo (--hf-repo or NIGHTSHIFT_HF_REPO)", file=sys.stderr)
        return 2
    repo = resolve_repo(repo, HfApi(token=token))
    prefix = f"w{args.wave:02d}-"
    sub = "labels" if args.labels else "episodes"
    if args.episodes:                       # only these: many jobs each pulling whole waves get rate-limited
        wanted = args.episodes.split(",")
        repo = f"{repo}-labels" if args.labels else repo
        snapshot_download(repo_id=repo, repo_type="dataset", local_dir=args.out, token=token,
                          allow_patterns=[f"{sub}/{e}.json" if args.labels else f"{sub}/{e}/*" for e in wanted])
        got = [e for e in wanted if (Path(args.out) / sub / (f"{e}.json" if args.labels else e)).exists()]
        print(f"pulled {len(got)} of {len(wanted)} {sub} from hf://datasets/{repo} into {args.out}")
        return 0 if len(got) == len(wanted) else 1
    if args.labels:
        repo, pattern = f"{repo}-labels", f"labels/{prefix}*.json"
    else:
        pattern = f"episodes/{prefix}*/*"
    snapshot_download(repo_id=repo, repo_type="dataset", allow_patterns=[pattern], local_dir=args.out, token=token)
    n = len(list((Path(args.out) / sub).glob(f"{prefix}*")))
    print(f"pulled {n} {sub} of wave {args.wave} from hf://datasets/{repo} into {args.out}")
    return 0 if n else 1


def cmd_bench_index(args: argparse.Namespace) -> int:
    from .bench.index import write_index
    idx = write_index(Path(args.out))
    print(json.dumps(idx["coverage"], indent=2))
    return 0


def cmd_bench_split(args: argparse.Namespace) -> int:
    """Assign every labelled, usable episode to a frozen split; earlier assignments never change."""
    from .bench import splits
    usable = None
    if args.bundles:
        usable = {p.parent.name for p in Path(args.bundles).glob("*/meta.json")
                  if json.loads(p.read_text(encoding="utf-8")).get("status") == "completed"}
    labels = splits.load_labels(Path(args.labels), usable)
    frozen_path = Path(args.frozen)
    try:
        families: dict[str, set[str]] = {}
        for f in Catalog.load():
            if f.usable and f.bench_variants:
                families.setdefault(f.mechanism, set()).add(f.flag)
        doc = splits.build(labels, splits.load(frozen_path), families)
    except splits.SplitError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 1
    splits.write(doc, frozen_path, Path(args.public) if args.public else None)
    print(json.dumps({"counts": doc["counts"], "unseen_faults": doc["unseen_faults"]}, indent=1))
    print(f"frozen splits -> {frozen_path}" + (f" (agent-safe view -> {args.public})" if args.public else ""))
    return 0


def cmd_bench_release(args: argparse.Namespace) -> int:
    """Index, split and describe everything in --out, then publish it to Hugging Face as a tagged release.

    Expects the bundles under <out>/episodes and the labels under <out>/labels (e.g. from `bench pull`). The frozen
    split file is updated in place: commit it afterwards. Without --push only the local files are written."""
    from .bench import splits
    from .bench.card import render
    from .bench.index import write_index
    out = Path(args.out)
    idx = write_index(out)
    usable = {e["episode_id"] for e in idx["manifest"]["episodes"] if e["usable"]}
    families: dict[str, set[str]] = {}
    catalog = Catalog.load()
    for f in catalog:
        if f.usable and f.bench_variants:
            families.setdefault(f.mechanism, set()).add(f.flag)
    try:
        doc = splits.build(splits.load_labels(out / "labels", usable), splits.load(Path(args.frozen)), families)
    except splits.SplitError as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 1
    splits.write(doc, Path(args.frozen), out / "splits.json")
    splits.write(doc, out / "labels" / "splits-labels.json")
    (out / "README.md").write_text(render(idx["manifest"], splits.public(doc), args.version, catalog),
                                   encoding="utf-8")
    print(json.dumps({"usable": len(usable), "splits": doc["counts"]}, indent=1))
    if not args.push:
        print(f"wrote README.md, manifest.json and splits.json in {out}; pass --push to publish")
        return 0
    from huggingface_hub import CommitOperationAdd, HfApi

    from .bench.sink import resolve_repo
    token, repo = os.environ.get("HF_TOKEN"), args.hf_repo or os.environ.get("NIGHTSHIFT_HF_REPO")
    if not (token and repo):
        print("✗ --push needs HF_TOKEN and a repo (--hf-repo or NIGHTSHIFT_HF_REPO)", file=sys.stderr)
        return 2
    api = HfApi(token=token)
    repo = resolve_repo(repo, api)
    for target, files in ((repo, ["README.md", "manifest.json", "splits.json"]),
                          (f"{repo}-labels", ["labels/splits-labels.json", "labels/coverage.json"])):
        ops = [CommitOperationAdd(path_in_repo=f, path_or_fileobj=str(out / f)) for f in files]
        api.create_commit(target, ops, repo_type="dataset", commit_message=f"NightShift-Bench {args.version}")
        api.create_tag(target, tag=args.version, repo_type="dataset", exist_ok=args.force)
        print(f"published hf://datasets/{target} @ {args.version}")
    return 0


def cmd_mcp_clients(args: argparse.Namespace) -> int:
    """Write a clients file for the local issuer, with a fresh secret kept in a file beside it."""
    import secrets

    from .obsmcp.tokens import hash_secret
    path = Path(args.clients)
    if path.exists() and not args.force:
        print(f"{path} exists (use --force to replace it)", file=sys.stderr)
        return 1
    secret = secrets.token_urlsafe(24)
    path.parent.mkdir(parents=True, exist_ok=True)
    clients = {"clients": [{"client_id": args.client_id, "secret_sha256": hash_secret(secret),
                            "tenants": args.tenants, "scopes": args.scopes}]}
    path.write_text(yaml.safe_dump(clients, sort_keys=False), encoding="utf-8")
    secret_file = path.with_suffix(path.suffix + ".secret")
    secret_file.write_text(secret + "\n", encoding="utf-8")
    with contextlib.suppress(OSError):
        secret_file.chmod(0o600)
    print(f"wrote {path} (client {args.client_id}); its secret is in {secret_file}: keep it out of git "
          "(.nightshift/ is gitignored)")
    return 0


def cmd_mcp_serve(args: argparse.Namespace) -> int:
    from .obsmcp.server import serve
    serve(Path(args.bundles), Path(args.clients), host=args.host, port=args.port)
    return 0


def cmd_mcp_triage(args: argparse.Namespace) -> int:
    """What the analysis tools say about one replayed episode, without a server (a quick look, and a demo)."""
    from .replay.source import BundleSource
    from .replay.tools import ObsTools
    tools = ObsTools(BundleSource(Path(args.bundles) / "episodes" / args.episode))
    alert = tools.get_alert() or {}
    print(f"alert: {alert.get('summary', alert.get('name'))} at {alert.get('fired_at')}")
    top = tools.top_anomalies(minutes=30)
    for a in top["anomalies"]:
        print(f"  {a['id']:44} {a['claim']}")
    if top["order"]:
        print(f"  {top['order']['id']:44} {top['order']['claim']}")
    path = tools.trace_critical_path()
    for e in path["error_origins"] + path["slow_operations"] + tools.log_patterns() + tools.recent_changes():
        print(f"  {e['id']:44} {e['claim']}")
    return 0


def cmd_eval_run(args: argparse.Namespace) -> int:
    from .eval.runner import run_eval
    factory = None
    if args.model_url:
        from .agent.llm import OpenAICompatible

        def factory(trial: int) -> OpenAICompatible:
            return OpenAICompatible(args.model_url, args.model, temperature=args.temperature, seed=1000 + trial)
    for system in args.system.split(","):
        run_eval(system, Path(args.bundles), Path(args.out), kind=args.transport, shard=args.shard, of=args.of,
                 trials=args.trials, model_factory=factory)
    return 0


def cmd_eval_grade(args: argparse.Namespace) -> int:
    import json

    from .eval.grade import grade, load_labels, load_runs, markdown
    res = grade(load_runs(Path(args.runs)), load_labels(Path(args.labels), Path(args.splits) if args.splits else None))
    Path(args.out).write_text(json.dumps(res, indent=1))
    print(markdown(res))
    return 0


def cmd_eval_site(args: argparse.Namespace) -> int:
    import json
    import os
    from datetime import UTC, datetime

    from .eval.grade import load_runs
    from .eval.site import build_site
    meta = {"built_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"), "commit": os.environ.get("GITHUB_SHA", ""),
            "dataset": args.dataset}
    n = build_site(json.loads(Path(args.results).read_text()), load_runs(Path(args.runs)), Path(args.out), meta)
    print(f"site: {n} run pages in {args.out}")
    return 0


def cmd_loop_run(args: argparse.Namespace) -> int:
    """Break the live shop, let the agent diagnose and fix it, and check that it recovered."""
    import random

    from .agent.llm import OpenAICompatible
    from .bench.exporters import JaegerExporter, K8sExporter, PrometheusExporter
    from .closedloop import ClosedLoop, LoopSettings, report
    from .remediation.actuators import KubectlActuator
    from .remediation.approval import AutoApprover, HumanApprover

    env = load_env(args.envs, args.env)
    if env["kind"] != "kubernetes":
        raise SystemExit("the closed loop needs a Kubernetes env")
    orch = build(args)
    orch.s.settle_timeout_s, orch.s.recovery_clean_checks, orch.s.restart_settle_s = 900.0, 3, 120.0
    if args.faults:
        specs = [parse_flag_spec(x, orch.catalog) for x in args.faults.split(",")]
    else:
        rng = random.Random(args.seed)
        pool = sorted((f for f in orch.catalog if f.usable and f.bench_variants), key=lambda f: f.flag)
        specs = [(f, rng.choice(f.bench_variants)) for f in rng.sample(pool, min(args.count, len(pool)))]

    def actuator(journal, rollback, still_active):
        return KubectlActuator(env["name"], env["namespace"], journal, rollback=rollback, still_active=still_active,
                               context=env.get("kube_context"))
    loop = ClosedLoop(orch, tenant=env["name"], prom=PrometheusExporter(env["prom_url"]),
                      jaeger=JaegerExporter(env.get("jaeger_url") or env["ui_url"]),
                      k8s=K8sExporter(env["namespace"], env.get("kube_context")),
                      model=OpenAICompatible(args.model_url, args.model, seed=1001),
                      approver=AutoApprover() if args.approve == "auto" else HumanApprover(),
                      actuator=actuator, out=Path(args.out), settings=LoopSettings(baseline_s=args.baseline_s))
    records = [loop.run(f, v, f"{args.name}-{i:02d}") for i, (f, v) in enumerate(specs, 1)]
    text = report(records)
    (Path(args.out) / "report.md").write_text(text + "\n", encoding="utf-8")
    print("\n" + text)
    # A wrong diagnosis is a result, not a broken run. Only a run that could not be carried out fails.
    return 1 if any(r["status"] == "aborted" for r in records) else 0


def cmd_loop_report(args: argparse.Namespace) -> int:
    from .closedloop import report
    paths = sorted(Path(args.out).glob("**/loops/*.json"))
    print(report([json.loads(p.read_text(encoding="utf-8")) for p in paths]))
    return 0 if paths else 1


def cmd_resilience_run(args: argparse.Namespace) -> int:
    from .eval.resilience import run_suite
    names = args.scenarios.split(",") if args.scenarios else None
    return run_suite(Path(args.bundles), Path(args.out), scenarios=names, count=args.episodes,
                     shard=args.shard, of=args.of, jobs=args.jobs, model_url=args.model_url, model=args.model,
                     slow_s=args.slow_s)


def cmd_resilience_child(args: argparse.Namespace) -> int:
    from .eval.resilience import child
    child(Path(args.bundles), args.episode, args.scenario, Path(args.state), model_url=args.model_url,
          model=args.model, slow_s=args.slow_s)
    return 0


def cmd_resilience_report(args: argparse.Namespace) -> int:
    from .eval.resilience import load_results, markdown, summarise
    res = summarise(load_results(Path(args.runs)), Path(args.labels) if args.labels else None)
    Path(args.out).write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(markdown(res))
    if not res["runs"] or (args.expect is not None and res["runs"] != args.expect):
        print(f"✗ {res['runs']} runs found, expected {args.expect or 'some'}", file=sys.stderr)
        return 1                            # no data is not "no duplicates"
    return 1 if res["duplicate_writes"] else 0


def cmd_resilience_sample(args: argparse.Namespace) -> int:
    from .eval.resilience import pick
    print(",".join(pick(json.loads(Path(args.splits).read_text(encoding="utf-8"))["episodes"], args.episodes)))
    return 0


def _read_json(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def cmd_train_episodes(args: argparse.Namespace) -> int:
    from .train.data import split_episodes
    print(",".join(split_episodes(_read_json(args.splits))))
    return 0


def cmd_train_pack(args: argparse.Namespace) -> int:
    from .train.data import pack
    n = pack(Path(args.bundles), Path(args.labels), _read_json(args.splits), Path(args.out), map(Path, args.add))
    print(f"packed {n} into {args.out} ({Path(args.out).stat().st_size / 1e6:.1f} MB)")
    return 0


def cmd_train_sample(args: argparse.Namespace) -> int:
    from .agent.llm import OpenAICompatible
    from .train.data import sample
    labels = _read_json(args.labels)
    if args.limit:
        labels = {e: labels[e] for e in sorted(labels)[::max(1, len(labels) // args.limit)][:args.limit]}
    print(sample(Path(args.bundles), labels, Path(args.out), lambda k: OpenAICompatible(
        args.model_url, args.model, temperature=args.temperature, seed=1000 + k), samples=args.samples,
        hinted=args.hinted, workers=args.workers, deadline_s=args.hours * 3600, log=lambda s: print(s, flush=True)))
    return 0


def cmd_train_build(args: argparse.Namespace) -> int:
    from .train.data import build, guard, markdown
    splits, labels = _read_json(args.splits), {}
    names = {p.parent.name for p in Path(args.samples).glob("*/*.json")}
    guard(names, splits)                            # before any label is opened
    for e in names:
        d = _read_json(str(Path(args.labels) / f"{e}.json"))
        labels[e] = {"service": d["root_cause_service"], "mechanism": d["mechanism"]}
    stats = build(Path(args.samples), labels, splits, Path(args.out), cap=args.cap, use_hinted=not args.no_hinted)
    print(markdown(stats))
    return 0 if stats["examples"]["train"] else 1


def cmd_train_stage(args: argparse.Namespace) -> int:
    from .train.kaggle import stage
    script = REPO_ROOT / "training" / "kaggle" / f"{args.job}.py"
    print(*stage(args.job, args.user or "", Path(args.payload), script, Path(args.out),
                 dict(kv.split("=", 1) for kv in args.env)))
    return 0


# --------------------------------------------------------------------------- parser


def make_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="nightshift")
    sub = p.add_subparsers(dest="group", required=True)
    chaos = sub.add_parser("chaos", help="fault injection and ground truth")
    csub = chaos.add_subparsers(dest="cmd", required=True)

    def common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--env", default="staging", help="env from infra/envs.yaml (default: staging)")
        sp.add_argument("--envs", type=Path, default=DEFAULT_ENVS)
        sp.add_argument("--labels", type=Path, default=DEFAULT_LABELS, help="ground-truth JSONL")
        sp.add_argument("--slo", type=Path, default=None, help="override SLO config (default: built-in)")
        sp.add_argument("--flag-file", default=None, help="compose env: path to demo.flagd.json")
        sp.add_argument("--no-verify", action="store_true", help="don't confirm changes via flagd OFREP")
        sp.add_argument("--skip-health", action="store_true", help="don't check Prometheus SLOs")
        sp.add_argument("--recovery-timeout", type=float, default=600.0)
        sp.add_argument("--allow-multi", action="store_true", help="allow more than one active fault")

    sp = csub.add_parser("list", help="show the fault catalog")
    sp.set_defaults(fn=cmd_list)
    sp = csub.add_parser("validate", help="check the catalog against a flagd config")
    common(sp)
    sp.add_argument("--flag-config", default=None, help="a demo.flagd.json file instead of the live one")
    sp.set_defaults(fn=cmd_validate)
    for name, fn, help_ in [("status", cmd_status, "active faults and what flagd serves"),
                            ("health", cmd_health, "baseline SLO check from Prometheus"),
                            ("labels", cmd_labels, "summary of the ground-truth log")]:
        sp = csub.add_parser(name, help=help_)
        common(sp)
        sp.set_defaults(fn=fn)
    sp = csub.add_parser("inject", help="inject one fault by hand (not recorded)")
    common(sp)
    sp.add_argument("flag", help="flag or flag:variant, e.g. paymentFailure:50%%")
    sp.add_argument("--force", action="store_true", help="skip the clean-baseline preflight")
    sp.set_defaults(fn=cmd_inject)
    sp = csub.add_parser("revert", help="turn faults off")
    common(sp)
    sp.add_argument("flag", nargs="?", default=None)
    sp.add_argument("--all", action="store_true")
    sp.set_defaults(fn=cmd_revert)
    sp = csub.add_parser("cycle", help="run recorded episodes: inject, hold, revert, wait for recovery")
    common(sp)
    sp.add_argument("--flags", default=None, help="comma list of flag[:variant] (default: 5, one per mechanism)")
    sp.add_argument("--hold", type=float, default=180.0, help="seconds each fault stays on")
    sp.add_argument("--retries", type=int, default=1, help="extra attempts for an episode with no visible impact")
    sp.set_defaults(fn=cmd_cycle)

    bench = sub.add_parser("bench", help="record NightShift-Bench episodes")
    bsub = bench.add_subparsers(dest="cmd", required=True)

    def plan_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--wave", type=int, required=True)
        sp.add_argument("--size", type=int, default=160, help="episodes in the wave")
        sp.add_argument("--seed", type=int, default=None, help="default: derived from the wave number")
        sp.add_argument("--hold", type=int, default=None, help="fixed hold in seconds (default: random 300-480)")
        sp.add_argument("--flags", default=None, help="comma list of flags to plan (default: all bench faults)")
        sp.add_argument("--plans", type=Path, default=DEFAULT_PLANS, help="where frozen wave plans live")

    sp = bsub.add_parser("plan", help="print a wave plan (or one shard of it)")
    plan_args(sp)
    sp.add_argument("--shard", type=int, default=None)
    sp.add_argument("--of", type=int, default=1)
    sp.add_argument("--freeze", action="store_true", help="write bench/plans/wave-NN.json (commit it before recording)")
    sp.add_argument("--force", action="store_true", help="with --freeze: overwrite an existing frozen plan")
    sp.set_defaults(fn=cmd_bench_plan)
    sp = bsub.add_parser("record", help="record this shard's episodes as bundles")
    common(sp)
    plan_args(sp)
    sp.add_argument("--shard", type=int, default=0)
    sp.add_argument("--of", type=int, default=1)
    sp.add_argument("--out", default="bench/out")
    sp.add_argument("--baseline-s", type=float, default=600.0, help="clean baseline recorded before each fault")
    sp.add_argument("--poll", type=float, default=30.0, help="health poll interval during the hold")
    sp.add_argument("--retries", type=int, default=1, help="extra attempts for an episode with no visible impact")
    sp.add_argument("--deadline-min", type=float, default=None, help="stop starting episodes after this long")
    sp.add_argument("--hf-repo", default=None, help="HF dataset repo (or NIGHTSHIFT_HF_REPO); needs HF_TOKEN")
    sp.set_defaults(fn=cmd_bench_record)
    sp = bsub.add_parser("push", help="upload bundles already on disk (e.g. from CI artifacts) to Hugging Face")
    sp.add_argument("--out", default="bench/out")
    sp.add_argument("--hf-repo", default=None, help="HF dataset repo (or NIGHTSHIFT_HF_REPO); needs HF_TOKEN")
    sp.set_defaults(fn=cmd_bench_push)
    sp = bsub.add_parser("pull", help="download a wave's bundles (or, with --labels, its labels) from Hugging Face")
    sp.add_argument("--wave", type=int, default=1)
    sp.add_argument("--out", default="bench/out")
    sp.add_argument("--labels", action="store_true", help="the sealed labels instead (for grading only)")
    sp.add_argument("--episodes", default=None, help="comma list: only these episodes, from any wave")
    sp.add_argument("--hf-repo", default=None, help="HF dataset repo (or NIGHTSHIFT_HF_REPO); needs HF_TOKEN")
    sp.set_defaults(fn=cmd_bench_pull)
    sp = bsub.add_parser("split", help="assign labelled episodes to the frozen train/validation/test splits")
    sp.add_argument("--labels", default="bench/out/labels")
    sp.add_argument("--bundles", default=None, help="episodes dir; only completed episodes are split")
    sp.add_argument("--frozen", default=str(REPO_ROOT / "bench" / "splits" / "v1.json"),
                    help="the frozen split file, updated in place")
    sp.add_argument("--public", default=None, help="also write the agent-safe view (episode -> split) here")
    sp.set_defaults(fn=cmd_bench_split)
    sp = bsub.add_parser("release", help="index, split and describe a pulled dataset, then tag it on Hugging Face")
    sp.add_argument("--out", default="bench/out")
    sp.add_argument("--version", default="v1.0")
    sp.add_argument("--frozen", default=str(REPO_ROOT / "bench" / "splits" / "v1.json"))
    sp.add_argument("--push", action="store_true", help="upload and tag (needs HF_TOKEN)")
    sp.add_argument("--force", action="store_true", help="move an existing tag")
    sp.add_argument("--hf-repo", default=None, help="HF dataset repo (or NIGHTSHIFT_HF_REPO)")
    sp.set_defaults(fn=cmd_bench_release)
    sp = bsub.add_parser("index", help="manifest with checksums, and a coverage report")
    sp.add_argument("--out", default="bench/out")
    sp.set_defaults(fn=cmd_bench_index)

    mcp = sub.add_parser("mcp", help="obs-mcp: the observability tools as an OAuth-protected MCP server")
    msub = mcp.add_subparsers(dest="cmd", required=True)
    sp = msub.add_parser("clients", help="create a clients file (and secret) for the local token issuer")
    sp.add_argument("--clients", default=".nightshift/mcp-clients.yaml")
    sp.add_argument("--client-id", default="agent")
    sp.add_argument("--tenants", nargs="+", default=["replay:*"], help="tenant names or globs this client may read")
    sp.add_argument("--scopes", nargs="+", default=["obs:read", "obs:propose"],
                    choices=["obs:read", "obs:propose", "obs:execute"])
    sp.add_argument("--force", action="store_true")
    sp.set_defaults(fn=cmd_mcp_clients)
    sp = msub.add_parser("serve", help="serve replayed episodes over Streamable HTTP, one tenant per episode")
    sp.add_argument("--bundles", default="bench/out", help="a folder with episodes/ (labels/ is never read)")
    sp.add_argument("--clients", default=".nightshift/mcp-clients.yaml")
    sp.add_argument("--host", default="127.0.0.1")
    sp.add_argument("--port", type=int, default=8765)
    sp.set_defaults(fn=cmd_mcp_serve)
    sp = msub.add_parser("triage", help="print the analysis tools' evidence for one replayed episode")
    sp.add_argument("episode")
    sp.add_argument("--bundles", default="bench/out")
    sp.set_defaults(fn=cmd_mcp_triage)

    e = sub.add_parser("eval", help="run systems over recorded incidents, grade them, build the results site")
    esub = e.add_subparsers(dest="eval_cmd", required=True)
    sp = esub.add_parser("run", help="investigate every alerting episode and store each run (labels are not read)")
    sp.add_argument("--system", required=True, help="B0, B1, B2, or a comma list")
    sp.add_argument("--bundles", default="bench/out", help="a folder with episodes/")
    sp.add_argument("--out", default="runs")
    sp.add_argument("--transport", choices=["mcp", "local"], default="mcp",
                    help="mcp: through obs-mcp over HTTP with OAuth (default); local: in process")
    sp.add_argument("--model-url", default=None, help="OpenAI-compatible server, e.g. http://127.0.0.1:8080")
    sp.add_argument("--model", default="qwen3-4b")
    sp.add_argument("--temperature", type=float, default=0.2)
    sp.add_argument("--trials", type=int, default=1)
    sp.add_argument("--shard", type=int, default=0)
    sp.add_argument("--of", type=int, default=1)
    sp.set_defaults(fn=cmd_eval_run)
    sp = esub.add_parser("grade", help="grade stored runs against the sealed labels")
    sp.add_argument("--runs", default="runs")
    sp.add_argument("--labels", default="bench/out/labels")
    sp.add_argument("--splits", default=str(REPO_ROOT / "bench" / "splits" / "v1.json"),
                    help="frozen split file, for per-split scores (missing file = no breakdown)")
    sp.add_argument("--out", default="results.json")
    sp.set_defaults(fn=cmd_eval_grade)
    sp = esub.add_parser("site", help="build the static results site")
    sp.add_argument("--results", default="results.json")
    sp.add_argument("--runs", default="runs")
    sp.add_argument("--out", default="site")
    sp.add_argument("--dataset", default="NightShift-Bench wave 1")
    sp.set_defaults(fn=cmd_eval_site)

    lp = sub.add_parser("loop", help="the live closed loop: break, diagnose, fix, verify")
    lsub = lp.add_subparsers(dest="cmd", required=True)
    sp = lsub.add_parser("run", help="run incidents end to end on a live cluster")
    common(sp)
    sp.add_argument("--faults", default=None, help="comma list of flag[:variant] (default: random)")
    sp.add_argument("--count", type=int, default=3, help="how many random faults")
    sp.add_argument("--seed", type=int, default=None, help="for the random choice of faults")
    sp.add_argument("--name", default="loop", help="prefix for incident ids; use a new one for each run")
    sp.add_argument("--model-url", required=True, help="OpenAI-compatible server, e.g. http://127.0.0.1:8080")
    sp.add_argument("--model", default="qwen3-4b")
    sp.add_argument("--approve", choices=["human", "auto"], default="human",
                    help="human: ask at the terminal (default); auto: approve what policy allows (throwaway clusters)")
    sp.add_argument("--baseline-s", type=float, default=600.0)
    sp.add_argument("--out", default="runs/loop")
    sp.set_defaults(fn=cmd_loop_run)
    sp = lsub.add_parser("report", help="summarise stored incidents")
    sp.add_argument("--out", default="runs/loop")
    sp.set_defaults(fn=cmd_loop_report)

    rs = sub.add_parser("resilience", help="replay incidents while the agent's own dependencies fail")
    rsub = rs.add_subparsers(dest="cmd", required=True)

    def res_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--bundles", default="bench/out", help="a folder with episodes/ (labels/ is never read)")
        sp.add_argument("--model-url", default=None, help="OpenAI-compatible server (default: a fixed rule, for tests)")
        sp.add_argument("--model", default="qwen3-4b")
        sp.add_argument("--slow-s", type=float, default=5.0, help="added latency in the slow-traces scenario")

    sp = rsub.add_parser("run", help="run every scenario on a sample of episodes, each in its own process")
    res_args(sp)
    sp.add_argument("--scenarios", default=None, help="comma list (default: all)")
    sp.add_argument("--episodes", type=int, default=12)
    sp.add_argument("--shard", type=int, default=0)
    sp.add_argument("--of", type=int, default=1)
    sp.add_argument("--jobs", type=int, default=1, help="runs at the same time")
    sp.add_argument("--out", default="runs/resilience")
    sp.set_defaults(fn=cmd_resilience_run)
    sp = rsub.add_parser("child", help="one run (used by `resilience run`)")
    res_args(sp)
    sp.add_argument("--episode", required=True)
    sp.add_argument("--scenario", required=True)
    sp.add_argument("--state", required=True)
    sp.set_defaults(fn=cmd_resilience_child)
    sp = rsub.add_parser("sample", help="the episodes a run of this size uses, by name")
    sp.add_argument("--splits", default=str(REPO_ROOT / "bench" / "splits" / "v1.json"))
    sp.add_argument("--episodes", type=int, default=12)
    sp.set_defaults(fn=cmd_resilience_sample)
    sp = rsub.add_parser("report", help="the resilience table; fails if any write was made twice")
    sp.add_argument("--expect", type=int, default=None, help="fail unless exactly this many runs are there")
    sp.add_argument("--runs", default="runs/resilience")
    sp.add_argument("--labels", default=None, help="sealed labels, to score the diagnoses")
    sp.add_argument("--out", default="resilience.json")
    sp.set_defaults(fn=cmd_resilience_report)

    tr = sub.add_parser("train", help="fine-tune the small model on a larger model's checked answers")
    tsub = tr.add_subparsers(dest="cmd", required=True)
    frozen = str(REPO_ROOT / "bench" / "splits" / "v1.json")
    sp = tsub.add_parser("episodes", help="the train and validation incidents, by name")
    sp.add_argument("--splits", default=frozen)
    sp.set_defaults(fn=cmd_train_episodes)
    sp = tsub.add_parser("pack", help="those incidents and their labels in one file (test incidents are refused)")
    sp.add_argument("--bundles", default="bench/out", help="a folder with episodes/")
    sp.add_argument("--labels", required=True)
    sp.add_argument("--splits", default=frozen)
    sp.add_argument("--add", nargs="*", default=[], help="extra files, e.g. the wheel")
    sp.add_argument("--out", default="payload.tar.gz")
    sp.set_defaults(fn=cmd_train_pack)
    sp = tsub.add_parser("sample", help="the teacher works each packed incident several times as the full agent")
    sp.add_argument("--bundles", required=True, help="the unpacked file")
    sp.add_argument("--labels", required=True, help="labels.json from the unpacked file")
    sp.add_argument("--out", default="samples")
    sp.add_argument("--model-url", required=True)
    sp.add_argument("--model", default="qwen3-30b-a3b")
    sp.add_argument("--temperature", type=float, default=0.7)
    sp.add_argument("--samples", type=int, default=8)
    sp.add_argument("--hinted", type=int, default=2, help="tries with the answer given, for incidents never solved")
    sp.add_argument("--workers", type=int, default=12)
    sp.add_argument("--hours", type=float, default=8, help="start no new run after this long")
    sp.add_argument("--limit", type=int, default=0, help="only this many incidents, spread over the list")
    sp.set_defaults(fn=cmd_train_sample)
    sp = tsub.add_parser("build", help="check the teacher's runs against the labels and write training examples")
    sp.add_argument("--samples", required=True)
    sp.add_argument("--labels", required=True)
    sp.add_argument("--splits", default=frozen)
    sp.add_argument("--cap", type=int, default=3, help="accepted runs per incident")
    sp.add_argument("--no-hinted", action="store_true")
    sp.add_argument("--out", default="data")
    sp.set_defaults(fn=cmd_train_build)
    sp = tsub.add_parser("stage", help="write the folders the Kaggle CLI uploads for one job")
    sp.add_argument("--job", choices=["teacher", "student"], required=True)
    sp.add_argument("--user", default=os.environ.get("KAGGLE_USERNAME"))
    sp.add_argument("--payload", required=True)
    sp.add_argument("--env", nargs="*", default=[], help="NAME=VALUE settings for the job")
    sp.add_argument("--out", default="kaggle-job")
    sp.set_defaults(fn=cmd_train_stage)
    return p


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to cp1252
    args = make_parser().parse_args(argv)
    try:
        return args.fn(args)
    except (OrchestratorError, BackendError, FlagError) as exc:
        print(f"✗ {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\ninterrupted (any active episode was reverted)", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
