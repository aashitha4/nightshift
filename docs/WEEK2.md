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

## Still to do (week 2 is done when)

- 20 valid bundles on Hugging Face: needs the `HF_TOKEN` secret and `NIGHTSHIFT_HF_REPO` variable (README).
- The recorder resumes after a killed job: record wave 1 (20 episodes), cancel it part-way, run it again.
- Week 5 records the full waves (2 × 160 episodes).
