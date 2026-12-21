# Week 2 log: the NightShift-Bench recorder

The recorder turns one chaos episode into a bundle the agent investigates (metrics, traces, logs, events,
topology, alert) and a sealed label it never sees. Week 2 was making that work on a live cluster: five short
test waves on GitHub Actions (`record-bench` workflow, 3 min baseline, 4 min hold), each one finding
something the offline tests could not.

## Test waves

| Wave | Run | Episodes | What it found | Fixed in |
|---|---|---|---|---|
| 90 | [50259119222](https://github.com/aashitha4/nightshift/actions/runs/50259119222) | 1 completed, 1 no_effect; 1 shard lost at cluster setup | No traces (Jaeger API 404), no span metrics (1m rate windows too short), colour codes in logs, one flag-evaluation log line survived redaction | `2bc6022` |
| 91 | [50270106654](https://github.com/aashitha4/nightshift/actions/runs/50270106654) | 1 completed, 3 no_effect (each retried once) | Traces work (Jaeger api_v3 found). Every metric export failed: one GC query made Prometheus reject the request (422) and the exporter stopped at the first failure. kafkaQueueProblems=1sec under the 1500 ms p95 limit; cartFailure=10% and adHighCpu invisible | `a27bd5d` |
| 92 | [50278286133](https://github.com/aashitha4/nightshift/actions/runs/50278286133) | 1 completed; 1 shard lost (record failed, then the upload hung until the 5h45m job limit, and GitHub kept no log) | First complete bundle: kafkaQueueProblems with metrics, traces and logs, no export errors | `2be2690` (step timeouts, log tail in the job summary) |
| 92 rerun | [50446613419](https://github.com/aashitha4/nightshift/actions/runs/50446613419) | 2 completed, both shards | No flag names anywhere, but flagd itself still visible: its span-rate and pod-CPU series, client spans to it, `demo.feature_flag.*` attributes, a provider-reconnect log line, its image digest | `ffd3d1c` |
| 93 | [50508824856](https://github.com/aashitha4/nightshift/actions/runs/50508824856) | 4 completed (1 after its retry), 0 lost | adHighCpu alerts on CPU (0.50 cores, its limit) both times. cartFailure 50% and 100% show up as checkout p95 of 7.5–8.9 s; 100% had no impact on its first try and the retry caught it | — |

## A complete bundle (wave 92 rerun)

| | paymentUnreachable (w92-0000) | kafkaQueueProblems=1sec (w92-0001) |
|---|---|---|
| First alert | 120 s after injection: `checkout: error ratio 0.291 > 0.02` | 90 s: `fraud-detection: p95 1376 ms > 500 ms` |
| Peak during hold | checkout error ratio 0.816 | fraud-detection p95 1379 ms |
| Recovery after revert | 285 s | 30 s |
| Metric points (all 11 queries returned data) | 19,232 | 13,142 |
| Spans in the bundle (all errors + 1 in 10 OK, 3 phases) | 5,341 | 5,283 |
| Log lines | 13,331 | 23,635 |
| Bundle size | 0.72 MB | 0.73 MB |
| Export errors | none | none |

The alert names the service where the symptom showed (checkout), not the root cause (payment); the label has
the root cause. That gap is what the agent has to close.

## Findings

**The Jaeger in demo 3.2.0 serves api_v3, not the legacy JSON API.** The proxy path `/jaeger/ui/api/traces`
returned 404. The exporter now talks to the Jaeger query service directly (new port-forward, 16686) and probes
api_v3 and legacy, with and without the UI base path, logging which one it found. api_v3 returns OTLP JSON
(hex or base64 ids), flattened to the same span rows as before.

**One bad query must not empty a bundle.** `rate({__name__=~"jvm_gc_duration_seconds_(sum|count)"})` drops the
metric name, so `_sum` and `_count` collide into duplicate series and Prometheus returns 422. The query is
fixed, and the exporter now records a rejected query in `export_errors` and keeps going.

**Rate windows have to match the scrape interval.** 1m windows returned no span-metric series; 5m (the same
window the health check uses) returns all of them.

**Redacting flag names is not enough.** The injection mechanism leaks through its side effects: flagd's own
request rate jumps when a flag changes, services reconnect to it, spans record flag values. The redactor now
drops every metric series, span, log line and image entry that mentions the flag provider, and a test writes a
bundle full of such data and checks that none of it survives. Replayed over the real wave-92 bundles, zero
mentions remain (2,447 metric points, 237 spans and 1 log line removed across the two bundles). The opaque `ConfigChange` event at
injection time stays on purpose: a real incident has a change log too, and it does not say what changed.

**Some faults cannot be seen at demo traffic, and the bench should not pretend they can.**
- `cartFailure` only fails `EmptyCart` (about 9 % of cart calls) and checkout tolerates the failure, so at 10 %
  there was one error in four minutes. The 10 % variant is dropped; 50 % and 100 % remain.
- `adHighCpu` raised ad's server p50 from about 2 ms to 5 ms and nothing else user-facing. It burns CPU, so the
  health check gained an optional per-service CPU limit (`max_cpu_cores`, container CPU averaged over 2 min).
  ad's is 0.25 cores: healthy is 0.003–0.014, its limit is 0.5.
- An episode with no visible impact is retried once and then recorded as `no_effect`. It is kept, but not
  counted as usable.
- Checked on wave 93: adHighCpu alerted 90 s after injection both times (`ad: cpu 0.25 cores > 0.25`, then 0.50
  at the hold's end). cartFailure 50 % and 100 % surfaced on checkout first, as p95 latency of 7.5–8.9 s
  rather than errors: the symptom is two hops from the cause, which is the kind of episode the bench wants.

**A lost CI job must still leave evidence.** Twice a shard failed and GitHub kept no job log. The record step
now times out at 320 min, uploads at 15, the port-forwards are stopped as a process group, and the last 60
lines of the recording log go to the job summary, which survives when the log does not.

**Change events say that something changed, not what.** The spec (7.2) asks for opaque change IDs. Events now
read `configuration change cfg-1a2b3c4d applied` (and later `rolled back`), with an ID hashed from the episode.

**Log severity has to follow each service's format.** Reading the replay tools' output on a real bundle showed
payment's multi-line object dumps counted as FATAL (`'service.criticality': 'critical'`). Severity now comes
from the format first (.NET prefixes, pino levels, `level=`, envoy brackets, HTTP status in access logs) and
from a capitalised word near the start of the line only as a fallback.

**Resuming without Hugging Face.** Each job first restores its shard's finished episodes and progress markers
from earlier runs' artifacts of the same wave, so a re-run records only what is missing even before the HF
token is set up. Tested against the two wave-92 runs: the finished episode, its label and its marker came back.

## Wave 1: the first full-length wave (20 items, 10-minute baseline, 5-8 minute holds)

Wave 1 is the first wave at bench settings: 20 items over 5 parallel jobs, a 600 s clean baseline before each
fault, and a random 300-480 s hold. It took three runs, and each one found something.

| Run | What happened | Fixed in |
|---|---|---|
| [50515233305](https://github.com/aashitha4/nightshift/actions/runs/50515233305) | Shards 0, 2 and 3 recorded their 12 items (15 bundles, no export errors, no leaks). Shards 1 and 4 ran into GitHub's 5h45m job limit: setup plus the 320-minute record step overran 345, so the upload never ran, and GitHub kept no log | `0bcce20`: a per-episode watchdog that reverts and stops the shard, 5-minute export budgets for traces and logs, a record budget counted from the job's start, timestamped unbuffered logs |
| [50591148359](https://github.com/aashitha4/nightshift/actions/runs/50591148359) | **Resume works:** shards 0, 2 and 3 restored their finished items from the first run and recorded nothing (shard 2's record step took 6 s). Shard 1 recorded its 4 items. Shard 4 recorded 2, then stopped cleanly and still uploaded: the previous episode's restart had left the frontend red, and the next episode's preflight refused to start. Shard 2's runner then hung in its upload and ignored its 15-minute timeout; the run was force-cancelled (its items were already safe from the first run) | `f2ce666`, `6eaad42` |
| [50612051678](https://github.com/aashitha4/nightshift/actions/runs/50612051678) | Only shard 4 had work left. w01-0014 alerted 151 s in on a container restart and completed; w01-0019 completed. The other four shards found every item finished and skipped cluster setup (3 minutes instead of about 25). They show as failed only because the debug step tailed a log the skipped record step never wrote | this commit (debug step made best-effort) |

### What wave 1 showed

| Outcome | Items |
|---|---|
| Completed, with an alert (14) | productCatalogLockContention, valkeyMemoryPressure, productCatalogFailure, adFailure, paymentFailure 10%, intlShippingSlowdown 5sec, imageSlowLoad 5sec, paymentUnreachable, kafkaConsumerDead, recommendationCacheFailure, cartFailure 50%, kafkaQueueProblems 1sec, adManualGc, adHighCpu |
| No effect on both tries (6) | aiSlowResponse 5sec, loadGeneratorFloodHomepage, failedReadinessProbe, emailMemoryLeak 100x, aiRunawayAgent, cartMetricCardinalityOverflow |

26 bundles in all (each no-effect item keeps both attempts). The first alert names where the symptom showed,
which is often not the root cause: payment's faults page on checkout, the product catalog's on checkout or
the frontend, the cart cache's on the frontend.

Every bundle was scanned for the fault's name, any of the 22 flag names, and any mention of the injection
mechanism (flagd, feature_flag, OpenFeature, OFREP) in every metric label, span attribute, log line, event and
file: none found. No bundle has an export error. Bundles are 0.7-1.2 MB each.

Every attempt with no effect was explained:

- **failedReadinessProbe (cart):** the flag makes cart's gRPC health check report unhealthy, but chart 0.43.1
  defines no readiness probe for cart, so nothing ever asks. Its values schema only allows `httpGet` probes,
  so `up.sh` now patches a gRPC probe onto the deployment (`infra/helm/cart-readiness-patch.yaml`, recorded
  in `VERSIONS.md`).
- **recommendationCacheFailure:** in run 2, recommendation was crash-looping mid-hold (Kubernetes `BackOff` at
  07:52:45), but the 5-minute span window had not caught up when the impact check ran at the end of the hold.
  Container restarts of the fault's services now count as impact, and time the first alert. In run 3 it
  alerted 151 s after injection (`recommendation: container restarted 1x`), and by the end of the hold the
  frontend had breached too (error ratio 0.030, p95 2856 ms).
- **emailMemoryLeak 100x:** email grew from 58 to 63 MB over a 333 s hold against a 100Mi limit, so it would
  take about 45 minutes to matter. The 100x variant is dropped; 1000x and 10000x remain.
- **aiSlowResponse:** agent's p95 went from about 185 ms to 14,750 ms, but the health check did not watch the
  agent. It now does (5 s p95 limit, optional while the agent has no traffic).
- **aiRunawayAgent, cartMetricCardinalityOverflow, loadGeneratorFloodHomepage:** no SLO breach in two tries
  each (agent CPU 0.05 to 0.12 cores; no user-facing change; frontend traffic roughly doubled, peaking at 11x,
  and the shop absorbed it). The bench is alert-driven, so these are out (`usable: false`, with the
  measurements in `faults.yaml`). **17 bench faults remain.**

### What changed in the recorder

**An episode has a wall-clock limit.** Every call already had a timeout, but nothing bounded their sum: a slow
backend could stack retries and exports past the job limit. Each attempt now runs under a watchdog (baseline +
hold + 50 minutes). Past it, the fault is reverted, the shard stops, and the episodes already finished are
uploaded.

**The record step stops 20 minutes before the job limit, counted from the job's start**, whatever the setup
took, so the debug and upload steps always run.

**A recording run rides out the previous episode's aftermath.** In run 2, the recovery check passed one second
after recommendation was restarted: without a readiness probe, a new pod is ready as soon as its container
starts, well before it serves. Its errors reached the 5-minute window a minute later, and the next preflight
ended the shard. Recording now pauses 2 minutes after a restart, needs 3 clean checks in a row to call
recovery, and lets an episode wait up to 15 minutes for red SLOs to clear before it starts. Active faults are
still refused at once.

**Wave plans are frozen.** A plan was a pure function of the catalog, so excluding faults after wave 1 started
re-shuffled it: at that commit, `w01-0014` was no longer the fault recorded under that id. `bench plan --freeze`
writes `bench/plans/wave-NN.json`, which wins over the computed plan and pins its size. Wave 1 is frozen from
the catalog both runs used, and all 19 items recorded by then match it.

**A shard with nothing left skips the cluster.** Restored shards used to spend about 20 minutes building a
cluster to record nothing.

**Pushing a wave that was recorded as artifacts.** `nightshift bench push` and the `push-bench` workflow upload
every complete bundle (and its label, to the separate labels repo) in one commit per repo, so nothing recorded
before the Hugging Face token existed is lost.

## Week 2: done

- **20 valid bundles on Hugging Face:** wave 1's 26 bundles, 20 progress markers and 26 labels were pushed by
  [push-bench](https://github.com/aashitha4/nightshift/actions/runs/50770984627) and read back from the Hub
  afterwards: bundles in a private dataset, labels in a separate private one.
- **The recorder resumes after a killed job:** wave 1's second run restored the finished items of three shards
  and recorded nothing for them; the third run recorded only the two items still missing.
- Getting the token in took three tries (twice the clipboard held something other than the token when it
  was saved), so push-bench now checks the secret's shape (prefix and length, never the value) before using it,
  takes the dataset owner from the token, and refuses placeholder repo names.
- Next: week 5 records the full waves (2 × 160 episodes), frozen first with `bench plan --freeze`.
