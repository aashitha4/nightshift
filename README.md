# NightShift

**An on-call SRE agent for real microservice incidents.** It diagnoses what broke with evidence it can check,
fixes things only with human approval, and verifies that the system recovered.

> Status: **week 1 of 12**: the target system and the chaos orchestrator. The agent comes in week 4.
> Full specification: [docs/NightShift_Project_Spec.pdf](docs/NightShift_Project_Spec.pdf).

## What week 1 builds

NightShift is graded against a real system, the [OpenTelemetry Astronomy Shop](https://opentelemetry.io/docs/demo/)
(demo 3.2.0, Helm chart 0.43.1), which ships 22 failure flags served by flagd. Week 1 makes those failures
**controllable and recorded**:

| Piece | What it does | Where |
|---|---|---|
| Fault catalog | All 22 demo flags mapped to ground truth: root-cause service, mechanism, bench intensities, revert rules | `nightshift/chaos/faults.yaml` |
| Flag editing | Pure functions over the flagd document, including the one targeting-rule flag (`productCatalogFailure`) | `nightshift/chaos/flags.py` |
| Backends | Flag file on disk (Compose) or inside the flagd pod (k3d, via the flagd-ui sidecar); flagd OFREP check; restarts | `nightshift/chaos/backends.py` |
| Baseline health | Per-service error ratio and p95 from the same span metrics the demo's Grafana uses | `nightshift/chaos/health.py`, `slo.yaml` |
| Orchestrator | Preflight → inject → confirm flagd serves it → hold → revert → restart if needed → wait until clean | `nightshift/chaos/orchestrator.py` |
| Ground truth | Append-only answer key for NightShift-Bench (the agent never reads it) | `bench/labels/ground_truth.jsonl` |
| Infra | One k3d cluster per env, Helm install, port-forwards; optional Compose override | `infra/` |

### Rules the orchestrator enforces (each one has a test)

- It won't start an episode unless no fault is active **and** baseline SLOs are green.
- A change only counts once **flagd itself** serves the new variant (OFREP), not when the file was written.
- Revert always runs, including on Ctrl-C or an exception during the hold.
- Faults whose damage outlives the flag (memory leaks) restart the service on revert.
- An episode is `completed` only when the shop is healthy again. Otherwise the cycle stops, because every
  later recording would be contaminated.
- Injecting a fault that is already active is a no-op. Multi-fault needs `--allow-multi`.
- Every episode, failed ones included, is written to the ground-truth log.

## Quickstart

### Offline (no cluster): tests

```bash
uv venv .venv && uv pip install --python .venv -e ".[dev]"   # or: python -m venv .venv && pip install -e ".[dev]"
.venv/bin/pytest -q            # Windows: .venv\Scripts\pytest -q
nightshift chaos list          # the fault catalog
```

### Live (k3d)

Needs Docker, [k3d](https://k3d.io), kubectl and Helm, plus about **6-8 GB free RAM per env** (the demo itself
asks for about 6 GB). Two envs need a 16-32 GB machine; a laptop with less should use a cloud VM
(step by step in [docs/VM.md](docs/VM.md), with `infra/scripts/bootstrap-vm.sh` and the one-shot
`infra/scripts/run-week1.sh`). All scripts are bash (Linux, macOS, WSL2).

```bash
infra/scripts/up.sh staging              # k3d cluster nightshift-staging + demo in namespace otel-demo
infra/scripts/port-forward.sh staging    # separate terminal: flagd 18016, Prometheus 19090, shop 18080

nightshift chaos health --env staging    # baseline: every user-path service should be "ok"
nightshift chaos status --env staging    # active faults (expect none)
nightshift chaos cycle  --env staging    # week-1 acceptance: 5 faults, inject -> hold 180 s -> revert -> recover
nightshift chaos labels                  # ground-truth summary
```

Open `http://127.0.0.1:18080/grafana` while the cycle runs and watch each fault appear and clear.

### Live (Docker Compose, lighter)

No rollback, restart or scale actions and no `failedReadinessProbe`, but it runs on smaller machines.
See `infra/compose/nightshift.override.yaml`, then use `--env compose`.

## Week-1 acceptance checklist

- [ ] `pytest` green
- [ ] `nightshift chaos validate --env staging` matches the live flagd config
- [ ] `nightshift chaos health --env staging` is CLEAN after about 10 minutes of load; thresholds in `slo.yaml` calibrated (about 2x the healthy values) and recorded in `docs/WEEK1.md`
- [ ] `nightshift chaos cycle --env staging` → **5/5 episodes completed** and back to a clean baseline
- [ ] Each fault seen in Grafana or Jaeger (screenshot per fault in `docs/WEEK1.md`)
- [ ] Check whether `valkeyMemoryPressure` recovers without a restart; update `faults.yaml`
- [ ] Repeat on `prod-sim` once there is room for a second cluster

## Layout

```
infra/          envs.yaml, k3d cluster template, Helm overrides, up/down/port-forward scripts, compose override
nightshift/     chaos/ (catalog, flags, backends, health, orchestrator, ground truth), cli.py
bench/labels/   ground truth (gitignored; the answer key)
tests/          offline tests with fakes for flagd, Prometheus, the clock; pinned demo flag fixture
```

## Versions

See `VERSIONS.md`. The flag fixture in `tests/fixtures/` is copied from open-telemetry/opentelemetry-demo 3.2.0
(Apache-2.0).

## License

MIT
