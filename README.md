# NightShift

**An open-weights on-call SRE agent for real microservice incidents.** It diagnoses what broke with evidence it
can check, proposes a fix that a policy engine and a human must approve, and verifies that the system recovered.
The model behind it is trained with reinforcement learning on incidents NightShift records itself.

Most incident-response demos grade an LLM on a story it was told. NightShift breaks a real microservice system on
purpose, records everything the system emitted while it was broken, seals the answer away, and then grades the
agent on whether it found the real cause, from evidence it can prove it was shown.

## How it works

```
 inject a fault ──► record the incident ──► replay it through obs-mcp ──► agent investigates ──► judge + policy
 (chaos engine)     (bundle + sealed label)  (tools, signed evidence)     (cites evidence)       (grade vs label)
```

1. **Break it.** A chaos orchestrator turns failures on and off in the
   [OpenTelemetry Astronomy Shop](https://opentelemetry.io/docs/demo/) (~20 services, Kafka, Valkey, Postgres,
   full Prometheus/Jaeger telemetry) on a throwaway k3d cluster, and only counts a fault once the system itself is
   serving it.
2. **Record it.** Each incident becomes a **bundle** (metrics, traces, logs, Kubernetes events, service graph,
   the alert) and a **sealed label** (what was broken, where, and how) that the agent never sees.
3. **Serve it.** **obs-mcp**, an OAuth-protected MCP server, exposes the same tools over a live cluster or a
   recorded incident. Deterministic analyzers turn raw telemetry into small facts with signed ids.
4. **Investigate.** The agent calls tools, forms hypotheses, and writes a diagnosis that cites evidence ids.
5. **Decide.** Code, not the model, verifies every citation, checks a proposed fix against policy, asks a human,
   executes, and confirms the SLOs recovered. The label decides whether the diagnosis was right.

Design rules: **LLM proposes, code decides** · **tools crunch numbers, LLMs reason** · **live and replay share one
interface** · **grade outcomes, not transcripts** · **escalation is a valid answer**.

## Components

| Part | What it is | State |
|---|---|---|
| **Chaos engine** | All 22 failure flags of the demo, mapped to ground truth (root-cause service, mechanism, intensities, revert rules); an orchestrator that injects, holds, reverts and waits for a clean baseline | ✅ built, tested live |
| **NightShift-Bench** | Labelled incidents recorded on throwaway clusters across up to 20 parallel GitHub Actions jobs, published to a private Hugging Face dataset | ✅ recorder built; first wave recorded |
| **obs-mcp** | Remote MCP server: Streamable HTTP, OAuth (audience, expiry, scopes), tenant isolation, signed evidence, the same tools over live clusters and recordings | ✅ built |
| **Analyzers** | Robust z-scores on RED and saturation signals, change points, first-anomaly order on the call graph, log templates, trace error origins and slow operations | ✅ built |
| **Agent** | LangGraph investigation: triage, parallel specialists (metrics, traces, logs, changes), a code-based judge that verifies every cited fact, a hypothesis tester, an LLM-free policy engine, approval gate, executor and SLO check | not built yet |
| **Model** | An open teacher model; rejection-sampling distillation into Qwen3-4B; then GRPO with rewards computed from the sealed labels | not built yet |
| **Incident memory** | Hybrid retrieval over runbooks and postmortems (BM25 + dense + RRF + cross-encoder), with its own retrieval eval | not built yet |
| **Evaluation** | Several systems (classic RCA baselines, a DSPy-optimized prompt baseline, the trained model), repeated trials, pass^k, confidence intervals, calibration, an unseen-fault-family split, red-team and resilience suites | not built yet |
| **Serving** | vLLM vs llama.cpp, FP16/AWQ/GGUF, speculative decoding, an "incident storm" load test | not built yet |
| **Showcase** | Incident Theater on GitHub Pages: replays of every run, plus a small model running in the browser (WebLLM) | not built yet |

## Results so far

| What | Result |
|---|---|
| Live chaos cycle on a GitHub Actions runner (5 faults, 5 mechanisms) | **5/5** injected, seen, reverted and back to a clean baseline; impact visible for 5/5 ([run](https://github.com/aashitha4/nightshift/actions/runs/50247754294)) |
| First bench wave | 20 planned incidents, **26 bundles**, 14 that raised an alert, 6 honestly filed as `no_effect`; 0 export errors; recording resumed cleanly after a killed job |
| Leakage | **0** fault names or traces of the injection mechanism in any bundle or any tool output |
| Analyzers on the 14 real incidents (replayed at the moment of the alert) | true root cause is the most anomalous service in **7/14** and in the top 3 in **13/14**; 116 citable facts |
| obs-mcp conformance (CI, real HTTP) | the same 17 tool calls give identical answers live and replayed; a tenant probing another tenant's services through every tool gets **zero rows** |

## Fault injection

NightShift is graded against a real system (demo 3.2.0, Helm chart 0.43.1), which ships 22 failure flags served by
flagd.

| Piece | What it does | Where |
|---|---|---|
| Fault catalog | All 22 demo flags mapped to ground truth: root-cause service, mechanism, bench intensities, revert rules | `nightshift/chaos/faults.yaml` |
| Flag editing | Pure functions over the flagd document, including the one targeting-rule flag | `nightshift/chaos/flags.py` |
| Backends | Flag file on disk (Compose) or inside the flagd pod (k3d); flagd OFREP check; restarts; pod restart counts | `nightshift/chaos/backends.py` |
| Baseline health | Per-service error ratio and p95 from the same span metrics the demo's Grafana uses, plus optional CPU limits | `nightshift/chaos/health.py`, `slo.yaml` |
| Orchestrator | Preflight → inject → confirm flagd serves it → hold → revert → restart if needed → wait until clean | `nightshift/chaos/orchestrator.py` |
| Ground truth | Append-only answer key (the agent never reads it) | `bench/labels/ground_truth.jsonl` |

Rules the orchestrator enforces (each one has a test):

- It won't start an episode unless no fault is active **and** baseline SLOs are green.
- A change only counts once **flagd itself** serves the new variant (OFREP), not when the file was written.
- Revert always runs, including on Ctrl-C or an exception during the hold.
- Faults whose damage outlives the flag (memory leaks) restart the service on revert.
- An episode is `completed` only when the shop is healthy again; otherwise the cycle stops, because every later
  recording would be contaminated.
- At the end of each hold it records which services breach their SLOs. A fault that ran but shows no impact on
  its root-cause or affected services ends `no_effect` (safe, but not a bench sample) and is retried once. Kafka
  consumers are measured on their consumer spans.
- A container restart of the fault's services during the hold (a crash loop, an OOM kill) counts as impact:
  span-metric SLOs can lag a crash by minutes.
- When recording, an episode that finds the SLOs red waits up to 15 minutes for them to clear, recovery needs 3
  clean checks in a row, and a restart is followed by a 2-minute pause (a restarted pod reports ready before it
  serves).

## NightShift-Bench: recording incidents

Each episode becomes a **bundle** the agent can investigate, plus a **sealed label** it never sees:

```
episodes/w01-0007/  meta.json  alert.json  metrics.parquet  traces.parquet  logs.parquet  events.jsonl  topology.json
labels/w01-0007.json          # flag, variant, root-cause service, mechanism, timings, impact
```

| Piece | What it does | Where |
|---|---|---|
| Wave plan | Deterministic episode list per wave (fault, variant, hold), sharded across CI jobs and frozen to `bench/plans/wave-NN.json` before recording, so catalog edits only reach new waves | `nightshift/bench/plan.py` |
| Recorder | Clean baseline → inject → hold (health polled; first breach becomes the alert) → revert → recover → export | `nightshift/bench/recorder.py` |
| Exporters | Prometheus range queries (15 s step), Jaeger spans (all errors, all spans of 1 s or more, 10 % of other OK spans), pod logs, Kubernetes events, image digests | `nightshift/bench/exporters.py`, `metrics.yaml` |
| Leakage guards | Flag names redacted everywhere; every metric, span, log line and image entry that mentions the flag provider dropped; change events opaque (`cfg-1a2b3c4d applied`); labels stored apart | `nightshift/bench/bundle.py` |
| Resumable queue | Finished items are marked done; re-running a wave records only what's missing; deadline-aware | `nightshift/bench/sink.py` |
| Publishing | Each episode is pushed to a private Hugging Face dataset as soon as it's written (labels to a separate private repo), then read back and checked | `HubSink` |
| CI | `record-bench` workflow: up to 20 parallel jobs, then a manifest and coverage index | `.github/workflows/record-bench.yml` |

```bash
nightshift bench plan --wave 2 --size 160 --freeze           # pin the wave (commit bench/plans/wave-02.json)
nightshift bench record --wave 2 --size 160 --shard 0 --of 20 --out bench/out
nightshift bench index --out bench/out                       # manifest.json + labels/coverage.json
```

To publish to Hugging Face, add a repository secret `HF_TOKEN` (a write token) and a repository variable
`NIGHTSHIFT_HF_REPO` (e.g. `nightshift-bench`; the account is taken from the token, or give `owner/name`).
Without them, bundles are kept as workflow artifacts, and the `push-bench` workflow (or `nightshift bench push`)
uploads them later.

## obs-mcp and the analyzers

The agent never sees raw telemetry dumps. It calls tools, and the analysis tools return small **evidence** facts.
Each has an id it can cite, the query that produced it, and a signature bound to the tenant it was served to:

```json
{"id": "ev:metrics:checkout:errors:0ca493", "kind": "metrics", "service": "checkout", "signal": "errors",
 "claim": "checkout error ratio rose from 0.000 to 0.356 ratio (robust z +178.0), starting about 2026-12-19T18:12:12Z",
 "data": {"baseline": 0.0, "incident": 0.356, "z": 178.0, "unit": "ratio", "onset": "..."},
 "query": {"tool": "top_anomalies", "metric": "span_calls_rate", "baseline": "until ...", "incident": "..."},
 "sig": "492f2a19..."}
```

| Piece | What it does | Where |
|---|---|---|
| Replay backend | A bundle frozen at its alert (it never reads `labels/`), or the live cluster through the same exporters and redactor, behind one interface | `nightshift/replay/source.py` |
| Read tools | `get_alert`, `list_metrics`, `query_metric` (named metrics only, no free PromQL), `search_logs`, `error_traces`, `service_graph`, `recent_changes`, `top_anomalies`, `trace_critical_path`, `log_patterns`, `get_runbook` | `nightshift/replay/tools.py` |
| Write tools | `propose_action` (must cite evidence served to the same tenant) and `execute_action`, each behind its own scope | `nightshift/obsmcp/server.py` |
| RED analyzer | Per-service request rate, error ratio, p95, CPU, memory, GC time, consumer lag and restarts: robust z against a baseline that ends before the incident, a practical-size test, and a least-squares change point for the onset | `nightshift/analyzers/red.py` |
| First-anomaly order | Anomalous services in onset order, and those with no anomalous callee (where a chain of symptoms bottoms out) | `nightshift/analyzers/red.py` |
| Log templates | Masks ids, numbers, addresses and durations; flags WARN+ templates that are new or 5× more frequent | `nightshift/analyzers/logs.py` |
| Traces | Where error chains start (traffic sources excluded), and which operations got slower, split into time inside and outside the callee | `nightshift/analyzers/traces.py` |
| Runbooks | Generic per-service runbooks; a test checks they never name a fault | `nightshift/replay/runbooks.yaml` |
| Evidence | `ev:` ids, HMAC-SHA256 signatures per tenant, a per-tenant ledger for the judge | `nightshift/evidence.py` |
| Auth | A local OAuth client-credentials issuer (RS256 JWTs, RFC 8414 metadata, JWKS); the server checks signature, issuer, audience, expiry and tenant and publishes protected-resource metadata | `nightshift/obsmcp/tokens.py` |

Security model: the tenant comes only from the token (no tool takes one); scopes `obs:read`, `obs:propose` and
`obs:execute` gate the tools, and a token without a scope does not even see the tools behind it. A conformance
suite runs in CI over real HTTP: schema, scope, token and cross-tenant tests, and live-vs-replay equality.

```bash
nightshift mcp triage w01-0012 --bundles bench/out    # the evidence for one recorded incident, no server
nightshift mcp clients                                # a client + secret for the local issuer (gitignored)
nightshift mcp serve --bundles bench/out              # http://127.0.0.1:8765/mcp, one tenant per episode
```

## Engineering notes

Things the live runs taught, each now handled in code and covered by a test:

- **"Injected" is not "in effect".** Writing the flag file proves nothing; the orchestrator waits until flagd
  serves the new variant. Even then, one service (ad) cached flags and missed a change when flagd's event stream
  dropped, so every episode also measures impact and is filed `no_effect` if nothing moved.
- **Some faults are invisible at demo traffic, and the bench says so.** A 10 % failure on a call that is 9 % of
  traffic produced one error in four minutes; that variant was dropped. CPU burn showed only as CPU, so the health
  check gained per-service CPU limits.
- **Redacting names is not enough to stop leakage.** The injection mechanism leaked through side effects: flagd's
  own request rate, reconnect log lines, span attributes, image digests. Everything that mentions the flag
  provider is dropped, and change events say that something changed, not what.
- **A pod with no readiness probe is "ready" the moment it starts.** Recovery after restarts looked instant; a
  settle pause and N consecutive clean checks fixed it, and cart got the readiness probe the chart lacks.
- **At the moment of an alert, the incident is one or two data points old.** The alert fires at the first breach
  of a 5-minute window, so the analyzers compare the last two points against a baseline that ends 6 minutes
  earlier; a 2.5-minute incident window averaged the signal away.
- **Sampling can hide the cause.** Keeping 1 in 10 OK spans lost every slow international-shipping call; the
  recorder now keeps every span of 1 s or more.
- **Evidence ids are content hashes, signatures are per tenant.** Two incidents with the same fact share an id,
  but a fact copied from one tenant to another fails the signature check.
- **A lost CI job must still leave evidence.** Step timeouts, process-group cleanup and a log tail in the job
  summary, because twice GitHub kept no job log at all.

## Quickstart

### Offline (no cluster)

```bash
uv venv .venv && uv pip install --python .venv -e ".[dev]"   # or: python -m venv .venv && pip install -e ".[dev]"
.venv/bin/pytest -q            # Windows: .venv\Scripts\pytest -q
nightshift chaos list          # the fault catalog
```

### Live (k3d)

Needs Docker, [k3d](https://k3d.io), kubectl and Helm, and about **16 GB RAM** for one env. Where to run it: a
GitHub Actions runner, a 4-core Codespace, or any Linux machine. See [docs/LIVE.md](docs/LIVE.md). All scripts
are bash (Linux, macOS, WSL2).

```bash
infra/scripts/up.sh staging              # k3d cluster nightshift-staging + demo in namespace otel-demo
infra/scripts/port-forward.sh staging    # separate terminal: flagd, Prometheus, Jaeger, the shop

nightshift chaos health --env staging    # baseline: every user-path service should be "ok"
nightshift chaos status --env staging    # active faults (expect none)
nightshift chaos cycle  --env staging    # 5 faults: inject -> hold 180 s -> revert -> recover
nightshift chaos labels                  # ground-truth summary
```

Or all of it in one go: `bash infra/scripts/run-chaos-cycle.sh staging`, or on GitHub with the **live-chaos**
workflow (Actions tab). Open `http://127.0.0.1:18080/grafana` while the cycle runs and watch each fault appear
and clear.

### Live (Docker Compose, lighter)

No rollback, restart or scale actions and no readiness-probe fault, but it runs on smaller machines. See
`infra/compose/nightshift.override.yaml`, then use `--env compose`.

## Layout

```
infra/          envs.yaml, k3d cluster template, Helm overrides, up/down/port-forward/run scripts, compose override
nightshift/     chaos/ (catalog, flags, backends, health, orchestrator, ground truth), cli.py
nightshift/     bench/ (wave plan, recorder, exporters, bundle writer, sinks, index)
nightshift/     replay/ (sources, tools, runbooks), analyzers/ (RED, logs, traces), obsmcp/ (issuer, server), evidence.py
bench/plans/    frozen wave plans
bench/labels/   ground truth (gitignored; the answer key)
docs/           LIVE.md (where and how to run live)
tests/          offline tests with fakes for flagd, Prometheus, Jaeger, Kubernetes and the clock; obs-mcp over real HTTP
```

## Versions

See `VERSIONS.md`. The flag fixture in `tests/fixtures/` is copied from open-telemetry/opentelemetry-demo 3.2.0
(Apache-2.0).

## License

[MIT](LICENSE)
