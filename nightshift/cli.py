"""`nightshift` command line. Week 1: the `chaos` commands."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import yaml

from .chaos.backends import (
    BackendError,
    DockerRestarter,
    FileFlagStore,
    KubectlFlagStore,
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

# Week-1 acceptance set: five faults, five different mechanisms, all visible within a couple of minutes.
WEEK1_CYCLE = [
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
    else:
        flag_file = Path(args.flag_file or env["flag_file"])
        if not flag_file.is_absolute():
            flag_file = (args.envs.parent.parent / flag_file).resolve()
        store, restarter = FileFlagStore(flag_file), DockerRestarter()
    verifier = None if args.no_verify else OfrepVerifier(env["ofrep_url"])
    health = None if args.skip_health else PrometheusHealthChecker(env["prom_url"], SloConfig.load(args.slo))
    settings = Settings(env=env["name"], is_kubernetes=env["kind"] == "kubernetes",
                        recovery_timeout_s=args.recovery_timeout, allow_multi=args.allow_multi,
                        no_effect_retries=getattr(args, "retries", 1))
    return Orchestrator(store, catalog, GroundTruthLog(args.labels), verifier=verifier, health=health,
                        restarter=restarter, settings=settings)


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
    raw = args.flags.split(",") if args.flags else WEEK1_CYCLE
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
    sp.add_argument("--flags", default=None, help="comma list of flag[:variant] (default: week-1 set of 5)")
    sp.add_argument("--hold", type=float, default=180.0, help="seconds each fault stays on")
    sp.add_argument("--retries", type=int, default=1, help="extra attempts for an episode with no visible impact")
    sp.set_defaults(fn=cmd_cycle)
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
