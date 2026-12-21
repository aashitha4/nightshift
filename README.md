# NightShift

**An open-weights on-call SRE agent for real microservice incidents.** It diagnoses what broke with evidence it
can check, proposes a fix that a policy engine and a human must approve, and verifies that the system recovered.
The model behind it is trained with reinforcement learning on incidents NightShift records itself.

> Status: **week 3 of 12 done**. Weeks 1 and 2 passed live on GitHub Actions, and wave 1 of NightShift-Bench is on
> a private Hugging Face dataset (20 items, 14 with an alert, 26 bundles, no leaks). Week 3 serves those incidents
> through obs-mcp, an OAuth-protected MCP server with per-tenant isolation and signed evidence. Its analyzers put
> the true root cause in the top 3 anomalous services for 13 of the 14 incidents. Findings:
> [docs/WEEK2.md](docs/WEEK2.md), [docs/WEEK3.md](docs/WEEK3.md).
> Full specification and build guide: [docs/NightShift_Project_Spec.pdf](docs/NightShift_Project_Spec.pdf) (v3).

## What it will be

| Part | What it is |
|---|---|
| **Target system** | The [OpenTelemetry Astronomy Shop](https://opentelemetry.io/docs/demo/): ~20 services, Kafka, Valkey, Postgres, full Prometheus/Jaeger telemetry, on k3d |
| **NightShift-Bench** | 300 labelled incidents recorded on throwaway Kubernetes clusters across 20 parallel GitHub Actions jobs, from flagd flags, Kubernetes-native faults and Chaos Mesh. Released on Hugging Face with a datasheet |
| **obs-mcp** | Remote MCP server (Streamable HTTP, OAuth with audience and scope checks, tenant isolation) serving the same telemetry tools over live clusters and recorded episodes |
| **Agent** | LangGraph investigation: triage, four parallel specialists, a code-based judge that verifies every cited fact, a hypothesis tester, an LLM-free policy engine, approval gate, executor and SLO check |
| **Model** | A ~30B open teacher; rejection-sampling distillation into Qwen3-4B; then GRPO with rewards computed from the sealed ground-truth labels |
| **Incident memory** | Hybrid retrieval over runbooks and postmortems (BM25 + dense + RRF + cross-encoder, contextual chunk headers), with its own retrieval eval |
| **Evaluation** | 7 systems (incl. classic RCA baselines and a DSPy-optimized prompt baseline), 3 trials each, pass^k, CIs, paired tests, calibration, an unseen-fault-family split, a red-team suite and a resilience suite |
| **Serving** | vLLM vs llama.cpp, FP16/AWQ/GGUF, speculative decoding, an "incident storm" load test |
| **Showcase** | Incident Theater on GitHub Pages: replays of every run, plus the 1.7B model running live in the browser (WebLLM) |

Design rules: **LLM proposes, code decides** · **tools crunch numbers, LLMs reason** · **live and replay share one
interface** · **grade outcomes, not transcripts** · **escalation is a valid answer**.

## Roadmap

| Week | Milestone |
|---|---|
| 1 | ✅ Fault catalog, chaos orchestrator, ground-truth log, CLI, tests, CI, live 5-fault run (5/5) · ⏳ per-fault signal checks |
| 2 | ✅ Recorder on GitHub Actions: episode bundles, resumable queue, Hugging Face push; wave 1 (20 items, 26 bundles) on a private HF dataset |
| 3 | ✅ Replay backend, obs-mcp v0 (OAuth, tenants, signed evidence), deterministic analyzers; live = replay and zero cross-tenant rows, tested over HTTP |
| 4 | **MVP**: agent v0 on base Qwen3-4B, tracing, rule and PageRank baselines, first results table on Pages |
| 5 | Kubernetes-native faults + Chaos Mesh, 300 episodes, frozen splits, dataset v1.0 |
| 6 | Judge, hypothesis tester, policy, approval, executor, resilience layer, nightly closed loop |
| 7 | Incident memory RAG and its retrieval eval |
| 8 | DSPy baseline, teacher generation, rejection sampling, SFT |
| 9 | GRPO with verifiable rewards and reward-hacking checks |
| 10 | Full evaluation, judge calibration, red-team suite |
| 11 | Serving study, quantized releases, WebLLM build |
| 12 | Incident Theater, write-up, video, upstream PRs |

## What week 1 builds

NightShift is graded against a real system (demo 3.2.0, Helm chart 0.43.1), which ships 22 failure flags served by
flagd. Week 1 makes those failures **controllable and recorded**:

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
- At the end of each hold it records which services breach their SLOs (`impact`). A fault that ran but
  shows no impact on its root-cause or affected services ends `no_effect` (safe, but not a bench sample)
  and is retried once (`--retries`). Kafka consumers are measured on their consumer spans.
- A container restart of the fault's services during the hold (a crash loop, an OOM kill) counts as impact:
  span-metric SLOs can lag a crash by minutes.
- When recording, an episode that finds the SLOs red waits up to 15 minutes for them to clear instead of
  stopping the run, recovery needs 3 clean checks in a row, and a restart is followed by a 2-minute pause
  before recovery is checked (a restarted pod reports ready before it serves).

## What week 2 builds: the NightShift-Bench recorder

Each episode becomes a **bundle** the agent can investigate, plus a **sealed label** it never sees:

```
episodes/w01-0007/  meta.json  alert.json  metrics.parquet  traces.parquet  logs.parquet  events.jsonl  topology.json
labels/w01-0007.json          # flag, variant, root-cause service, mechanism, timings, impact
```

| Piece | What it does | Where |
|---|---|---|
| Wave plan | Deterministic episode list per wave (fault, variant, hold), sharded across CI jobs; frozen to `bench/plans/wave-NN.json` before recording, so catalog edits only reach new waves | `nightshift/bench/plan.py` |
| Recorder | Clean baseline → inject → hold (health polled; first breach becomes the alert) → revert → recover → export | `nightshift/bench/recorder.py` |
| Exporters | Prometheus range queries (15 s step), Jaeger spans (all errors, all spans ≥ 1 s from wave 2, 10 % of other OK spans, per phase), pod logs, k8s events, image digests | `nightshift/bench/exporters.py`, `metrics.yaml` |
| Leakage guards | Flag names redacted everywhere; every metric, span, log line and image entry that mentions the flag provider dropped; labels stored apart | `nightshift/bench/bundle.py` |
| Resumable queue | Finished items are marked done; re-running a wave records only what's missing; deadline-aware | `nightshift/bench/sink.py` |
| Publishing | Each episode is pushed to a private Hugging Face dataset as soon as it's written (labels to a separate private repo) | `HubSink` |
| CI | `record-bench` workflow: up to 20 parallel jobs, then a manifest + coverage index | `.github/workflows/record-bench.yml` |

```bash
nightshift bench plan --wave 2 --size 160                    # what wave 2 will record
nightshift bench plan --wave 2 --size 160 --freeze           # pin it (commit bench/plans/wave-02.json)
nightshift bench record --wave 2 --size 160 --shard 0 --of 20 --out bench/out
nightshift bench index --out bench/out                       # manifest.json + labels/coverage.json
```

To publish to Hugging Face, add a repository secret `HF_TOKEN` (a write token) and a repository variable
`NIGHTSHIFT_HF_REPO` (e.g. `nightshift-bench`; the account is taken from the token, or give `owner/name`). Without them, bundles are kept as workflow artifacts;
once the secret is there, the `push-bench` workflow uploads a wave that was recorded as artifacts only
(`nightshift bench push` does the same from a local folder).

## What week 3 builds: replay, analyzers and obs-mcp

The agent never sees raw telemetry dumps. It calls tools, and the analysis tools return small **evidence**
facts. Each fact has an id it can cite, the query that produced it, and a signature bound to its tenant:

```json
{"id": "ev:metrics:checkout:errors:0ca493", "kind": "metrics", "service": "checkout", "signal": "errors",
 "claim": "checkout error ratio rose from 0.000 to 0.356 ratio (robust z +178.0), starting about 2026-12-19T18:12:12Z",
 "data": {"baseline": 0.0, "incident": 0.356, "z": 178.0, "unit": "ratio", "onset": "..."},
 "query": {"tool": "top_anomalies", "metric": "span_calls_rate", "baseline": "until ...", "incident": "..."},
 "sig": "492f2a19..."}
```

| Piece | What it does | Where |
|---|---|---|
| Replay backend | A bundle frozen at its alert, or the live cluster, behind one interface | `nightshift/replay/source.py` |
| Tools | 11 read tools (templated metrics only, bounded windows) + `propose_action` / `execute_action` behind their own scopes | `nightshift/replay/tools.py` |
| Analyzers | Robust z-scores on RED and saturation signals, change points, first-anomaly order on the call graph, log templates, trace error origins and slow operations | `nightshift/analyzers/` |
| Evidence | `ev:` ids, HMAC signatures per tenant, a per-tenant ledger for the judge | `nightshift/evidence.py` |
| obs-mcp | Streamable HTTP (MCP Python SDK), a local OAuth issuer (RS256 JWTs), checks on audience, expiry, scopes and tenant, protected-resource metadata, and a tenant taken only from the token | `nightshift/obsmcp/` |

```bash
nightshift mcp triage w01-0012 --bundles bench/out    # the evidence for one recorded incident, no server
nightshift mcp clients                                # a client + secret for the local issuer (gitignored)
nightshift mcp serve --bundles bench/out              # http://127.0.0.1:8765/mcp, one tenant per episode
```

## Quickstart

### Offline (no cluster): tests

```bash
uv venv .venv && uv pip install --python .venv -e ".[dev]"   # or: python -m venv .venv && pip install -e ".[dev]"
.venv/bin/pytest -q            # Windows: .venv\Scripts\pytest -q
nightshift chaos list          # the fault catalog
```

### Live (k3d)

Needs Docker, [k3d](https://k3d.io), kubectl and Helm, and about **16 GB RAM** for one env (the demo itself asks
for about 6 GB). Where to run it: a GitHub Actions runner, a 4-core Codespace, or any Linux machine. See
[docs/LIVE.md](docs/LIVE.md). All scripts are bash (Linux, macOS, WSL2).

```bash
infra/scripts/up.sh staging              # k3d cluster nightshift-staging + demo in namespace otel-demo
infra/scripts/port-forward.sh staging    # separate terminal: flagd 18016, Prometheus 19090, shop 18080

nightshift chaos health --env staging    # baseline: every user-path service should be "ok"
nightshift chaos status --env staging    # active faults (expect none)
nightshift chaos cycle  --env staging    # week-1 acceptance: 5 faults, inject -> hold 180 s -> revert -> recover
nightshift chaos labels                  # ground-truth summary
```

Or all of it in one go: `bash infra/scripts/run-week1.sh staging`, or on GitHub with the **live-week1** workflow (Actions tab). Open `http://127.0.0.1:18080/grafana` while
the cycle runs and watch each fault appear and clear.

### Live (Docker Compose, lighter)

No rollback, restart or scale actions and no `failedReadinessProbe`, but it runs on smaller machines.
See `infra/compose/nightshift.override.yaml`, then use `--env compose`.

## Week-1 acceptance checklist

- [x] `pytest` green (128 tests, offline)
- [x] `nightshift chaos validate --env staging` matches the live flagd config
- [x] `nightshift chaos health --env staging` is CLEAN after about 10 minutes of load; healthy values recorded in `docs/WEEK1.md`
- [ ] Thresholds in `slo.yaml` tightened per service from the measured values
- [x] `nightshift chaos cycle --env staging` → **5/5 episodes completed** and back to a clean baseline (live-week1 workflow, 18 Dec 2026)
- [ ] Each fault seen in Grafana or Jaeger (screenshot per fault in `docs/WEEK1.md`); run 3's impact check saw 5/5
- [ ] Check whether `valkeyMemoryPressure` recovers without a restart; update `faults.yaml`

## Layout

```
infra/          envs.yaml, k3d cluster template, Helm overrides, up/down/port-forward/run scripts, compose override
nightshift/     chaos/ (catalog, flags, backends, health, orchestrator, ground truth), cli.py
nightshift/     bench/ (wave plan, recorder, exporters, bundle writer, sinks, index)
nightshift/     replay/ (sources, tools, runbooks), analyzers/ (RED, logs, traces), obsmcp/ (issuer, server), evidence.py
bench/labels/   ground truth (gitignored; the answer key)
docs/           specification PDF, LIVE.md, WEEK1.md, WEEK2.md, WEEK3.md
tests/          offline tests with fakes for flagd, Prometheus, the clock; pinned demo flag fixture
```

## Versions

See `VERSIONS.md`. The flag fixture in `tests/fixtures/` is copied from open-telemetry/opentelemetry-demo 3.2.0
(Apache-2.0).

## License

[MIT](LICENSE)
