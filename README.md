# NightShift

**An open-weights on-call SRE agent for real microservice incidents.** It diagnoses what broke with evidence it
can check, proposes a fix that a policy engine and a human must approve, and verifies that the system recovered.
It runs on a small open model, and includes the pipeline to fine-tune that model on incidents it records itself.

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
| **Chaos engine** | All 22 failure flags of the demo plus 10 Kubernetes-native faults through Chaos Mesh (network delay, packet loss, memory stress), mapped to ground truth (root-cause service, mechanism, intensities, revert rules); an orchestrator that injects, holds, reverts and waits for a clean baseline | ✅ built, tested live |
| **NightShift-Bench** | Labelled incidents recorded on throwaway clusters across up to 20 parallel GitHub Actions jobs, published to a private Hugging Face dataset with frozen splits, a [datasheet](docs/DATASHEET.md) and tagged releases | ✅ recorder, splits and releases built |
| **obs-mcp** | Remote MCP server: Streamable HTTP, OAuth (audience, expiry, scopes), tenant isolation, signed evidence, the same tools over live clusters and recordings | ✅ built |
| **Analyzers** | Robust z-scores on RED and saturation signals, change points, first-anomaly order on the call graph, log templates, trace error origins and slow operations | ✅ built |
| **Agent** | LangGraph investigation: triage, parallel specialists (metrics, traces, logs, changes), a code-based judge, hypotheses, a probe, a verdict with guided decoding, a citation check; fallback, budgets, checkpoints, OpenTelemetry spans | ✅ built, runs on base Qwen3-4B |
| **Remediation** | A rule-based policy engine, signed approvals, an executor that writes exactly once, and an SLO check that the system recovered; a nightly live closed loop | ✅ built |
| **Model** | An open teacher model; rejection-sampling distillation into Qwen3-4B; then GRPO with rewards computed from the sealed labels | ✅ first distilled model trained, [released](https://github.com/aashitha4/nightshift/releases/tag/student-v1) and scored: a small gain that is not statistically significant (see [Training the small model](#training-the-small-model)); GRPO not done yet |
| **Incident memory** | Hybrid retrieval over runbooks and postmortems (BM25 + dense + RRF + cross-encoder), with its own retrieval eval | not built yet |
| **Evaluation** | Several systems (classic RCA baselines, a DSPy-optimized prompt baseline, the trained model), repeated trials, pass^k, confidence intervals, calibration, an unseen-fault-family split, red-team and resilience suites | ✅ runner, graders, two classic baselines, the unseen-family split and the resilience suite built; DSPy baseline, trained model, calibration and red-team suites not built yet |
| **Serving** | vLLM vs llama.cpp, FP16/AWQ/GGUF, speculative decoding, an "incident storm" load test | not built yet |
| **Showcase** | Incident Theater on GitHub Pages: replays of every run, plus a small model running in the browser (WebLLM) | ✅ [site live](https://aashitha4.github.io/nightshift/); in-browser model not built yet |

## Results so far

| What | Result |
|---|---|
| Live chaos cycle on a GitHub Actions runner (5 faults, 5 mechanisms) | **5/5** injected, seen, reverted and back to a clean baseline; impact visible for 5/5 ([run](https://github.com/aashitha4/nightshift/actions/runs/50247754294)) |
| Chaos Mesh faults on the same runner (10 faults: network delay, packet loss, memory pressure) | **10/10** injected, impact visible and removed, cluster back to a clean baseline; memory faults on checkout and recommendation took effect only on the automatic second attempt, in both this run and a [repeat](https://github.com/aashitha4/nightshift/actions/runs/50995352822) ([run](https://github.com/aashitha4/nightshift/actions/runs/50980181136)) |
| First bench wave | 20 planned incidents, **26 bundles**, 14 that raised an alert, 6 honestly filed as `no_effect`; 0 export errors; recording resumed cleanly after a killed job |
| Second bench wave (27 faults, 14 families, 20 parallel jobs) | 240 planned incidents, **237 recorded**, 281 bundles, **203 that raised an alert**; 34 filed `no_effect` after the automatic retry; 3 left unrecorded when their jobs ran out of time |
| Leakage | **0** fault names or traces of the injection mechanism in any bundle or any tool output |
| Analyzers on the 14 real incidents (replayed at the moment of the alert) | true root cause is the most anomalous service in **7/14** and in the top 3 in **13/14**; 116 citable facts |
| obs-mcp conformance (CI, real HTTP) | the same 17 tool calls give identical answers live and replayed; a tenant probing another tenant's services through every tool gets **zero rows** |
| Agent on base Qwen3-4B vs classic RCA (217 incidents, [eval run](https://github.com/aashitha4/nightshift/actions/runs/52926751682)) | root-cause service right in **69%** of incidents vs 41% for PageRank and 35% for the most anomalous service (McNemar p < 0.001); **63%** on the held-out test split, **57%** on fault families it never saw in development; every cited id verified |
| Fine-tuned Qwen3-4B vs the base model (the 81 incidents outside the training split, same code and evidence) | right service **78% vs 67%** (9 fixed, 0 broken, p = 0.004); right service and failure type **35% vs 20%** (p = 0.008). Not significant on unseen fault families alone |
| Live closed loop, model on the same runner (3 chosen faults) | **2 of 3 fixed by the agent alone**: right service, rollback allowed by policy, SLOs clean about 4 minutes after the write. On the third it blamed the wrong service, so its rollback had nothing to undo ([run](https://github.com/aashitha4/nightshift/actions/runs/51789929031)) |
| Nightly live closed loop, random faults (4 nights, 12 faults) | 11 raised an alert; right service in **7 of 11**, **6 of 11 fixed** with no person involved |
| Agent under failures (12 recorded incidents × 11 scenarios, 60 real process kills or repeat deliveries) | **132/132** runs finished, **0 duplicate writes** ([run](https://github.com/aashitha4/nightshift/actions/runs/51793486294)) |

## Fault injection

NightShift is graded against a real system (demo 3.2.0, Helm chart 0.43.1), which ships 22 failure flags served by
flagd. Ten more faults come from [Chaos Mesh](https://chaos-mesh.org) 2.8.10: network delay and packet loss on a
service's pods, and memory stress inside its container. They break the system from outside the application, the
way most real incidents start, and they give the bench failure families no flag covers.

| Piece | What it does | Where |
|---|---|---|
| Fault catalog | All 22 demo flags mapped to ground truth: root-cause service, mechanism, bench intensities, revert rules; Chaos Mesh templates that expand to one fault per target service (`netDelay@cart`) | `nightshift/chaos/faults.yaml` |
| Flag editing | Pure functions over the flagd document, including the one targeting-rule flag | `nightshift/chaos/flags.py` |
| Backends | Flag file on disk (Compose) or inside the flagd pod (k3d); flagd OFREP check; Chaos Mesh experiments through kubectl; restarts; pod restart counts | `nightshift/chaos/backends.py` |
| Baseline health | Per-service error ratio and p95 from the same span metrics the demo's Grafana uses, plus optional CPU limits | `nightshift/chaos/health.py`, `slo.yaml` |
| Orchestrator | Preflight → inject → confirm flagd (or Chaos Mesh) serves it → hold → revert → restart if needed → wait until clean | `nightshift/chaos/orchestrator.py` |
| Ground truth | Append-only answer key (the agent never reads it) | `bench/labels/ground_truth.jsonl` |

Rules the orchestrator enforces (each one has a test):

- It won't start an episode unless no fault is active **and** baseline SLOs are green.
- A change only counts once **flagd itself** serves the new variant (OFREP), not when the file was written. A
  Chaos Mesh experiment only counts once Chaos Mesh reports it injected into every selected pod, and revert waits
  until the experiment is gone.
- A leftover Chaos Mesh experiment is an active fault: preflight refuses to start, and `revert --all` removes it.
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
| Leakage guards | Fault names redacted everywhere; every metric, span, log line and image entry that mentions the flag provider or Chaos Mesh dropped; change events opaque (`cfg-1a2b3c4d applied`); experiments in a namespace that is not recorded; labels stored apart | `nightshift/bench/bundle.py` |
| Resumable queue | Finished items are marked done; re-running a wave records only what's missing; deadline-aware | `nightshift/bench/sink.py` |
| Publishing | Each episode is pushed to a private Hugging Face dataset as soon as it's written (labels to a separate private repo), then read back and checked | `HubSink` |
| CI | `record-bench` workflow: up to 20 parallel jobs, then a manifest and coverage index | `.github/workflows/record-bench.yml` |
| Splits | `train` / `validation` / `test`, frozen; test holds out two whole failure families and one fault in each large family | `nightshift/bench/splits.py`, `bench/splits/v1.json` |
| Releases | Manifest, public splits and a dataset card uploaded and tagged on both Hugging Face repos | `release-bench` workflow |

```bash
nightshift bench plan --wave 2 --size 160 --freeze           # pin the wave (commit bench/plans/wave-02.json)
nightshift bench record --wave 2 --size 160 --shard 0 --of 20 --out bench/out
nightshift bench index --out bench/out                       # manifest.json + labels/coverage.json
nightshift bench release --out bench/out --version v1.0      # splits, dataset card; --push uploads and tags
```

**Splits.** The test split asks three questions at once:

| Test subset | Holds | Question |
|---|---|---|
| `unseen_family` | every episode of two families the agent never trains on: packet loss and memory pressure | Can it diagnose a kind of failure it has never seen? |
| `unseen_fault` | every episode of one fault in each family with three or more faults | Can it spot a known kind of failure in a new place? |
| `seen` | 10% of the remaining episodes | Does it work in distribution? |

Validation takes another 10%; the rest is train. Assignment is a pure function of the episode ids and a published
salt, held-out faults are picked from the catalog rather than from whatever was recorded first, and an episode
never changes split once frozen. The public `splits.json` maps episodes to splits only; which test subset an
episode is in says something about its answer, so that stays with the labels. The [datasheet](docs/DATASHEET.md)
covers the rest, including what the sealed labels do and do not protect against.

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
| Path delays | Time that calls between two services lose on the way: the caller's span minus the callee's, against the same pair before the incident, pinned on the service that explains most of the delayed pairs. This separates a slow network from a slow service | `nightshift/analyzers/traces.py` |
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

## The agent and its evaluation

```
 triage ─┬─ metrics ─┐
         ├─ traces  ─┤
         ├─ logs    ─┼─ judge ── hypothesize (LLM) ── probe ── diagnose (LLM) ── check
         └─ changes ─┘   code                          tools                     code
```

| Step | What it does |
|---|---|
| Triage | Reads the alert and the service graph |
| Specialists | Four in parallel, each calling obs-mcp: anomalies, error origins and slow operations, new log templates, Kubernetes events |
| Judge (code) | Rejects anything that isn't signed evidence, then scores candidate services from the specialists' findings (z-score, deepest anomalous service, error-origin share, slowdown, path delay, new log templates, events, PageRank) |
| Hypothesize (LLM) | Up to three root-cause hypotheses, each with the evidence ids behind it, and the one service to probe next |
| Probe | Looks deeper at that service: its error origins and slow calls, its logs down to INFO, its runbook |
| Diagnose (LLM) | The verdict: service, mechanism, 1–6 cited ids, a confidence, and a decision (`root_cause` or `escalate`) |
| Check (code) | Every cited id must be evidence this run was served; others are dropped, and confidence is capped if nothing cited is about the named service |
| Propose (LLM, live only) | Picks one action from a fixed list for the service already named. It has no way to run it |

The model talks to any OpenAI-compatible server (llama.cpp, vLLM) with **JSON-schema guided decoding**: the
service and mechanism must come from the known lists and each cited id from the facts it was shown, so a small
model can't produce a malformed or invented answer. If the model is down or over budget, the run returns the
PageRank answer and records that it did. Budgets cap tool calls and model calls. LangGraph's SQLite checkpointer
resumes a killed run without repeating its tool calls (tested). Every step emits an OpenTelemetry span with the
GenAI semantic conventions (model, tokens, tool name), stored with the run and exported to Arize Phoenix when
`OTEL_EXPORTER_OTLP_ENDPOINT` is set.

**How it is measured.** The eval workflow (`.github/workflows/eval.yml`) serves Qwen3-4B (GGUF Q4_K_M, checksum
pinned) with llama.cpp on the runners' CPUs, one shard per job. Every system investigates every alerting incident
**through obs-mcp over HTTP with a per-incident OAuth token**. Every run is stored: verdict, citations, tool calls,
prompts, outputs and spans. Grading is a separate step and the only one that reads the sealed labels, so a grader
fix never needs a rerun. It reports accuracy with Wilson 95% intervals, pass^k over repeated trials, top-3
accuracy, evidence precision, tokens, wall time and paired exact McNemar tests. The results and a replay of every
run are published as Incident Theater: **https://aashitha4.github.io/nightshift/**.

| System | What it is |
|---|---|
| B0 | Rule baseline: the most anomalous service by robust z-score |
| B1 | Classic RCA: personalized PageRank on the anomaly-weighted call graph (the MonitorRank / MicroRCA family) |
| B2 | Base Qwen3-4B in the full agent, no tuning |
| S1 | The same agent with the [fine-tuned adapter](#training-the-small-model), scored only outside the training split |

Results on all 217 alerting incidents of waves 1 and 2, one trial each
([eval run](https://github.com/aashitha4/nightshift/actions/runs/52926751682), replays on the site):

| System | Root-cause service (95% CI) | Service + mechanism | Top 3 | Evidence precision | Tokens / incident | Wall time p50 (CPU) |
|---|---|---|---|---|---|---|
| B0 most anomalous service | 35% (29–42%) | n/a | 54% | 100% | 0 | 0.05 s |
| B1 PageRank RCA | 41% (34–47%) | n/a | 58% | 100% | 0 | 0.06 s |
| **B2 base Qwen3-4B, full agent** | **69% (63–75%)** | 33% | 84% | 100% | 3,429 | 155 s |

By split (incidents in brackets). Three wave-1 test incidents were looked at while building the agent. Since then, evidence
and scores have been tuned on training incidents only:

| System | train (136) | validation (14) | test (67) | test: seen faults (18) | test: unseen fault (19) | test: unseen family (30) |
|---|---|---|---|---|---|---|
| B0 | 36% | 50% | 30% | 50% | 16% | 27% |
| B1 | 43% | 50% | 34% | 56% | 37% | 20% |
| **B2** | **71%** | **86%** | **63% (51–73%)** | **78%** | **58%** | **57% (39–73%)** |
| **S1** | not scored | **93%** | **75% (63–84%)** | **94%** | **74%** | **63% (46–78%)** |

**Correction.** The [first run](https://github.com/aashitha4/nightshift/actions/runs/51242148022) on these incidents
reported 68% overall, 63% on test and 53% on unseen families. In all 57 network-fault incidents the evidence had
included a Kubernetes event written by the fault injector, `PodNetworkChaos/<pod>`, which names the broken pod. The
filter covered spans, logs and metrics but not events. It now covers events when recording, replaying and running
live. Without the leak the same agent got [67%, 61% and 50%](https://github.com/aashitha4/nightshift/actions/runs/52700442004).

**What the path-delay fact changed.** The base model almost never told a slow network from a slow service. The traces
hold the difference, so an analyzer now states it. It was designed on training incidents, checked on all 136 of them,
then frozen and run once per model on the other 81. Same model, old evidence against new:

| Base Qwen3-4B | Incidents | Service: before | Service: after | Service and type: before | Service and type: after |
|---|---|---|---|---|---|
| Training, network delay | 20 | 10 | 14 | 1 | 12 |
| Training, everything else | 116 | 83 | 82 | 44 | 44 |
| Held out, network delay | 14 | 11 | 11 | 1 | 4 |
| Held out, everything else | 67 | 41 | 43 | 13 | 12 |

On held-out incidents alone the base model's change is within noise (service 52 to 54, p = 0.73; service and type 14 to
16, p = 0.69). The fine-tuned model makes far better use of the same fact, see
[Training the small model](#training-the-small-model).

How to read it:

- The base-model agent beats PageRank on 67 incidents and loses on 5 (exact McNemar p < 0.001, paired by incident). On the
  14 wave-1 incidents alone the same lead was not significant; the larger wave settles it.
- The lead is widest where the loudest symptom is not the cause. Database lock contention (70% vs 0% for both
  baselines), a datastore out of memory (30% vs 0%), queue backlogs (85% vs 40%), packet loss (48% vs 4%), network
  delay (74% vs 32% for PageRank) and error injection (68% vs 32%).
- Nobody wins where the cause is also the loudest service. CPU saturation, GC pressure and memory leaks
  are 89–100% for every system.
- Weak spots of the base model: latency injection (40%, against 35% for the baselines), packet loss (48%, an unseen
  family) and failure types (33%), where it still says `error_injection` for most incidents.
- The agent rarely escalates (3% of incidents) and cites only ids that exist; 72% of its citations are about the
  service it blames, the rest about symptoms elsewhere.

## Acting on a diagnosis

```
 agent ── propose_action ──► evidence check ─► policy ─► approval ─► journal ─► write ─► journal ─► SLOs clean?
 (obs:propose)               └──────────────── server side, code only ────────────────────────────┘
```

The agent's token can read and propose. It never holds `obs:execute`, and an execute token alone is not enough
either: the server also wants a signed approval of that exact proposal.

| Piece | What it does | Where |
|---|---|---|
| Policy | Plain rules, each decision names its rule. **Deny:** unknown action, data stores and platform services, unknown service, evidence that does not verify, no evidence about the target, replica limit, a service changed in the last 15 minutes. **Needs a person:** a second write on one incident, confidence under 60% (which includes every fallback answer). It never reads text the model wrote | `nightshift/remediation/policy.py`, `policy.yaml` |
| Approval | An HMAC-signed grant bound to a hash of the proposal, valid for 10 minutes. A person approves at the terminal; the auto-approver used on throwaway clusters approves only what policy allows. Nobody can approve a deny | `approval.py` |
| Journal | SQLite, synced to disk: proposals, approvals, served evidence, and every write before and after it is made | `journal.py` |
| Executor | One write per incident, action and service, one writer at a time. Restarts stamp the pod template with the action's key and scaling sets an absolute count, so a repeat changes nothing. After a crash it asks the cluster whether the write landed before doing anything | `gate.py`, `actuators.py` |
| Rollback | The agent sees only that some configuration changed. The control plane knows which service each change touched, so rolling back "the last change to X" helps only if X is the right answer | `actuators.py` |
| Recovery | Three clean SLO checks in a row; a check that gets no answer is not a clean one | `controller.py` |

**The live closed loop** (`closed-loop` workflow, nightly) starts a cluster, injects a random fault, waits for an
SLO alert, and leaves the rest to the agent, with the model running on the same machine. Whatever the agent does,
the harness reverts the fault at the end, and an incident counts as fixed only if the fault was gone and the SLOs
were clean before that.

```bash
nightshift loop run --env staging --count 1 --model-url http://127.0.0.1:8080    # asks you before it writes
```

First live run (three error-injection faults, picked by hand, Qwen3-4B sharing four CPU cores with the cluster;
[run](https://github.com/aashitha4/nightshift/actions/runs/51789929031)):

| Injected in | Blamed | Outcome | Alert → verdict | Write → SLOs clean |
|---|---|---|---|---|
| payment | agent ✗ | nothing to roll back; fault left on for the harness to revert | 506 s | - |
| ad | ad ✓ | **fixed** | 464 s | 240 s |
| cart | cart ✓ | **fixed** | 395 s | 256 s |

Three incidents say that the loop works, not how often. The nightly run picks its faults at random, which is the fairer
number: over its first four completed nights ([1](https://github.com/aashitha4/nightshift/actions/runs/51869792060), [2](https://github.com/aashitha4/nightshift/actions/runs/52027167241), [3](https://github.com/aashitha4/nightshift/actions/runs/52192107501),
[4](https://github.com/aashitha4/nightshift/actions/runs/52654263261); a fifth stopped while the cluster was being set up), 11 of 12 faults raised an
alert, 7 were blamed on the right service and 6 were fixed. The four wrong answers came with 85–95% confidence, and
each rollback found nothing to undo. In the other miss the agent restarted a leaking service: the SLOs came
back but the fault was still switched on, so it is not counted as fixed.

Two things to read from the first run: the SLOs use a 5-minute window,
so most of the recovery time is that window emptying; and the miss came with 90% confidence. A CPU jump in another
service (z = 97) outscored payment, the real cause. Policy let the action through,
because nothing in the rules can tell a confident wrong answer from a right one.

## When its own dependencies fail

An on-call agent works while things are broken, so NightShift expects its own tools to break too: retries with
full jitter, a circuit breaker per telemetry backend, model fallback, and budgets for tool calls, model calls and
wall time. A backend that does not answer is reported as missing, never as "no anomalies". If the model is gone
the run still ends with the PageRank answer, marked as degraded, and proposes nothing.

The resilience suite (`resilience` workflow) replays recorded incidents while one thing at a time goes wrong. Each
run is its own process and goes through obs-mcp, policy, approval and execution. Kills are real `SIGKILL`s,
followed by a restart on the same state. The cluster is simulated and obeys every write, so a duplicate would be
counted; a test removes the protection and checks that two writes appear.

```bash
nightshift resilience run --bundles bench/out --episodes 3 --model-url http://127.0.0.1:8080
nightshift resilience report --runs runs/resilience        # exits 1 if anything was written twice
```

Results with Qwen3-4B ([run](https://github.com/aashitha4/nightshift/actions/runs/51793486294)):

| What breaks | Runs | Finished | Right service | Fell back to rules | Killed | Acted | On the wrong service | Duplicate writes |
|---|---|---|---|---|---|---|---|---|
| nothing broken | 12 | 12/12 | 8/12 | 0 | - | 12 | 4 | 0 |
| model server dies after its first answer | 12 | 12/12 | 5/12 | 12 | - | 0 | 0 | 0 |
| Prometheus down | 12 | 12/12 | 5/12 | 0 | - | 6 | 1 | 0 |
| Jaeger down | 12 | 12/12 | 4/12 | 0 | - | 9 | 5 | 0 |
| Jaeger slow on every query | 12 | 12/12 | 8/12 | 0 | - | 12 | 4 | 0 |
| 30% of tool calls drop the connection | 12 | 12/12 | 8/12 | 0 | - | 12 | 4 | 0 |
| killed while investigating | 12 | 12/12 | 8/12 | 0 | 12 | 12 | 4 | 0 |
| killed after approval, before the write | 12 | 12/12 | 9/12 | 0 | 12 | 12 | 3 | 0 |
| killed with the write journaled but not made | 12 | 12/12 | 8/12 | 0 | 12 | 12 | 4 | 0 |
| killed after the write, before it was recorded | 12 | 12/12 | 8/12 | 0 | 12 | 12 | 4 | 0 |
| same incident delivered twice | 12 | 12/12 | 8/12 | 0 | - | 12 | 4 | 0 |

132 runs with qwen3-4b, 132 finished, 0 duplicate writes.

- **Kills cost nothing.** Killed runs resumed from their last checkpoint and reached the same accuracy, and no
  incident was ever written to twice, including when the process died between the write and its record.
- **Losing a telemetry source costs accuracy, and the agent partly notices.** Without metrics it acted on half as
  many incidents, and 5 of those 6 were right. Without traces it was less careful: 5 of 9 actions were wrong.
- **Wrong actions are the open problem.** With nothing broken, 4 of 12 approved actions named the wrong service, at
  85–95% confidence. That matches the agent's accuracy, and it is why a person approves by default and the
  auto-approver is only for throwaway clusters. Better-calibrated confidence is a goal for training.
- Three of the twelve incidents are network faults recorded before the injector-event fix (see the correction above),
  so read the accuracy columns with that in mind. Finishing, resuming and duplicate writes do not depend on it.
- Twelve incidents per row are enough to count duplicates, not to rank scenarios by accuracy.

## Training the small model

The base model finds the right service far more often than the right failure type. When the training data was made, before
the path-delay fact existed, it got both right in 45 of the 136 training incidents. It named network delay correctly once in 20, and slow responses, lock contention and
garbage-collection pressure never. Training examples come from a larger open model, filtered against the sealed labels.

1. **Sample.** Qwen3-30B-A3B works every training incident several times as the same agent, with the same tools and
   prompts the student will see. It is a mixture of experts with about 3B active weights, so a 3-bit file runs on
   the CPU of an ordinary GitHub runner, split over parallel jobs.
2. **Check.** Code keeps a run only if the service and failure type match the sealed label, every citation verifies,
   and at least one is about the failing service. At most 3 runs per incident, so easy faults don't dominate.
3. **Fill gaps.** For training incidents the teacher never solves, it is told the answer and must argue it from the
   facts. These runs are marked, capped at one per incident, refused if they mention the hint, and counted
   separately; `--no-hinted` leaves them out.
4. **Correct the confidence.** Accepted answers are all right, so copying their stated confidence would teach the
   student to be certain every time. It is replaced by how often the teacher named the right service on that incident.
   Reasoning cut off by the length limit is trimmed to its last full sentence.
5. **Train.** QLoRA on Qwen3-4B, loss on the answer only, checkpoint picked on validation incidents.
6. **Serve and compare.** The adapter is converted to GGUF and loaded on the exact base file the untrained agent uses,
   then scored only on incidents outside the training split.

What the teacher produced ([run](https://github.com/aashitha4/nightshift/actions/runs/52700494972), 136 training
incidents, 8 tries each):

| Failure type | Incidents | Right service (all tries) | Right service and type | Incidents with training examples | of them only with the answer given |
|---|---|---|---|---|---|
| error_injection | 25 | 71% | 54% | 24 | 5 |
| network_latency | 20 | 28% | 0% | 20 | 20 |
| latency_injection | 17 | 40% | 35% | 10 | 1 |
| memory_leak | 16 | 88% | 27% | 15 | 4 |
| queue_backlog | 16 | 53% | 27% | 13 | 8 |
| the other seven types | 42 | 68% | 23% | 39 | 23 |
| **all** | **136** | **60%** | **28%** | **121** | **61** |

- **The teacher is not better than the student.** Over the 150 training and validation incidents it named the right service in 62% of tries and
  service plus type in 28%. The untrained 4B model got 69% and 33% on the same incidents and evidence. The two were not run alike
  (the teacher is compressed to 3 bits and samples at temperature 0.7 for variety; the student ran once at 0.2), but
  size alone did not help. What the filter adds is the label check, not a smarter model.
- **Every network-delay example was written with the answer given**, so what the student learns there is how to argue
  the cause from the facts, not something the teacher found.
- The result is 418 training examples (prompt and answer pairs) from 214 runs, and 24 validation examples from only 4
  incidents, so the validation loss that picks the checkpoint is a rough guide.

**Result.** QLoRA on one T4 took 46 minutes; validation loss fell from 0.79 to 0.25. Scored on the 81 incidents outside
the training split ([eval run](https://github.com/aashitha4/nightshift/actions/runs/52926751682)), same incidents, same evidence and one trial for both models:

| | Incidents | Service: base | Service: trained | Service and type: base | Service and type: trained |
|---|---|---|---|---|---|
| Validation | 14 | 86% | 93% | 43% | 64% |
| Test: seen faults | 18 | 78% | 94% | 22% | 61% |
| Test: unseen fault | 19 | 58% | 74% | 32% | 42% |
| Test: unseen family | 30 | 57% | 63% | 0% | 0% |
| **All held out** | **81** | **67%** | **78%** | **20%** | **35%** |

- **The trained model is better.** On the service it fixes 9 incidents and breaks none (exact McNemar p = 0.004). On
  service plus type it fixes 15 and breaks 3 (p = 0.008). On the 67 test incidents alone the service result is 63%
  against 75% (p = 0.008), and service plus type 15% against 28% (p = 0.035).
- **It took training and evidence together.** With the evidence it was trained on, the same adapter
  [scored 70% against 64%](https://github.com/aashitha4/nightshift/actions/runs/52904391328), which was not significant
  (p = 0.125), and called 13 of 14 network delays a slow service. With the path-delay fact, which it never saw in
  training, it names 10 of the 14 correctly; the base model names 4.
- **These incidents have now been scored twice for the trained model.** The first result pointed at the network
  confusion, although the base model showed it on training incidents too. The fix was designed on training incidents
  only, but this is not a fully fresh test; a new wave of incidents would be.
- **Fault families it never saw stay hard.** The service gain there (57% to 63%) is 2 incidents out of 30, well within
  noise, and neither model ever names the type. Both tend to call packet loss a slow service, a slow network or an error.
- Finished sentences carried over: 11 of 81 explanations end mid-sentence, against 47 for the base model.

Test incidents cannot get in: sampling and building both read the frozen split and stop on anything else.

```bash
nightshift train sample --labels labels-store/labels --model-url http://127.0.0.1:8080 --out samples
nightshift train build --samples samples --labels labels-store/labels --out data
python -m nightshift.train.sft --data data --out adapter   # needs a GPU for the 4B model
```

`teacher.yml` samples the teacher and builds the dataset. [`training/finetune.ipynb`](training/finetune.ipynb) trains the
4B model on one Colab T4 GPU without any tokens. `eval.yml` scores the adapter. `train-smoke.yml` runs the whole path on Qwen3-0.6B and a
CPU (sample, build, train, convert, serve, let the agent use it), so mistakes show up before GPU time is spent.

## Engineering notes

Things the live runs taught, each now handled in code and covered by a test:

- **Look for a missing fact before training on a confusion.** Neither model could tell a slow network from a slow
  service, because no fact said where the time went. One analyzer took the trained model from 0 to 10 of 14 held-out
  network delays without another training run.
- **The same fact can arrive under two ids.** Different tools report the same finding, so 22% of the facts in the final
  prompt were repeats. The model now sees each claim about a service once.
- **Read the model's answers, not only its scores.** The injector-event leak passed every test and moved the headline by
  only one point. It showed up when a teacher answer cited "a PodNetworkChaos event" as evidence. The leak test had
  passed an empty event list; it now uses the events Chaos Mesh really writes.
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
- **A boolean field is a question the model may read differently.** On the first full run, Qwen3-4B set
  `escalate: true` on all 14 incidents, even at 95% confidence: it read the flag as "page a human about this
  incident". Every answer was graded as a hand-over, although the service it named was right in 10 of 14. The verdict
  now asks for an explicit decision, `root_cause` or `escalate`, with a sentence on when each applies.
- **A frozen split must not depend on what was recorded first.** The first draft picked held-out faults from the
  faults present in the labels, so the choice would have moved as waves arrived. They now come from the catalog
  and are written into the split file the first time.
- **An empty table can look like a perfect one.** The first resilience run died while downloading its data, and the
  report still printed "0 duplicate writes" and passed. It now fails unless every expected run is there.
- **A restarted server must recognise what it served before.** Evidence and its signing key used to live in memory,
  so a proposal made after a crash would have cited facts nobody could verify. Both are now in the journal.
- **A lost CI job must still leave evidence.** Step timeouts, process-group cleanup and a log tail in the job
  summary, because twice GitHub kept no job log at all.

## Quickstart

### Offline (no cluster)

```bash
uv venv .venv && uv pip install --python .venv -e ".[dev]"   # or: python -m venv .venv && pip install -e ".[dev]"
.venv/bin/pytest -q            # Windows: .venv\Scripts\pytest -q
nightshift chaos list          # the fault catalog
```

### Evaluate (no cluster)

```bash
nightshift eval run --system B0,B1 --bundles bench/out --out runs      # baselines, through obs-mcp
llama-server -m Qwen3-4B-Q4_K_M.gguf --jinja -c 8192 --port 8080       # any OpenAI-compatible server
nightshift eval run --system B2 --bundles bench/out --out runs --model-url http://127.0.0.1:8080 --trials 3
nightshift eval grade --runs runs --labels bench/out/labels            # the only step that reads labels
nightshift eval site --runs runs --out site                            # Incident Theater
```

`nightshift bench pull --wave 1` downloads a wave from the private Hugging Face dataset (needs `HF_TOKEN`); on
GitHub, the **eval** workflow does all of the above and deploys the site.

### Live (k3d)

Needs Docker, [k3d](https://k3d.io), kubectl and Helm, and about **16 GB RAM** for one env. Where to run it: a
GitHub Actions runner, a 4-core Codespace, or any Linux machine. See [docs/LIVE.md](docs/LIVE.md). All scripts
are bash (Linux, macOS, WSL2).

```bash
infra/scripts/up.sh staging              # k3d cluster nightshift-staging + demo in otel-demo + Chaos Mesh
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
nightshift/     bench/ (wave plan, recorder, exporters, bundle writer, sinks, index, splits, dataset card)
nightshift/     replay/ (sources, tools, runbooks), analyzers/ (RED, logs, traces), obsmcp/ (issuer, server), evidence.py
nightshift/     agent/ (graph, model client, toolbox, resilience, tracing), eval/ (baselines, runner, graders, resilience suite, site)
nightshift/     train/ (teacher sampling, checks, QLoRA)
nightshift/     remediation/ (policy, approval, journal, gate, actuators, controller), closedloop.py
training/       pinned training packages, the Colab notebook, the CPU smoke test
bench/plans/    frozen wave plans
bench/splits/   frozen dataset splits
bench/labels/   ground truth (gitignored; the answer key)
docs/           LIVE.md (where and how to run live), DATASHEET.md (the dataset, its splits and its limits)
tests/          offline tests with fakes for flagd, Prometheus, Jaeger, Kubernetes and the clock; obs-mcp over real HTTP
```

## Versions

See `VERSIONS.md`. The flag fixture in `tests/fixtures/` is copied from open-telemetry/opentelemetry-demo 3.2.0
(Apache-2.0).

## License

[MIT](LICENSE)
