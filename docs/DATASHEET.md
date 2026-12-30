# Datasheet: NightShift-Bench

Following *Datasheets for Datasets* (Gebru et al., 2021). Numbers are for the current release; the manifest and the
dataset card on Hugging Face carry the exact counts of each tagged version.

## Motivation

**Why was it created?** To grade on-call agents on real incidents rather than on a story they are told. Most
incident-response evaluations hand a model a written description, or a log excerpt chosen by someone who knew the
answer. NightShift-Bench breaks a real microservice system on purpose, records everything the system emitted while
it was broken, and keeps the answer in a separate place, so an agent has to find the cause the way an engineer
would: from the telemetry.

**What task?** Root-cause analysis. Given an alert and the telemetry around it, name the service where the problem
started and the failure mechanism, citing evidence. Escalating is a valid answer and is scored separately.

**Who built it?** The NightShift project ([github.com/aashitha4/nightshift](https://github.com/aashitha4/nightshift)),
as the training and evaluation data for its agent.

## Composition

**What is an instance?** One *episode*: a single fault injected into the OpenTelemetry Astronomy Shop (demo 3.2.0,
about 20 services plus Kafka, Valkey and Postgres) on a fresh k3d cluster, held for 5 to 8 minutes, then reverted.

| File | Contents |
|---|---|
| `alert.json` | The first SLO breach during the hold: service, signal, threshold, time |
| `metrics.parquet` | Prometheus range queries at a 15 s step: RED metrics per service and operation, CPU, memory, restarts, Kafka lag |
| `traces.parquet` | Jaeger spans: every error span, every span of 1 s or more, and 10% of other spans |
| `logs.parquet` | Pod logs of the shop's services, with severity and trace id where the service logs them |
| `events.jsonl` | Kubernetes events of the shop's namespace, plus configuration changes as opaque ids |
| `topology.json` | The service call graph, from the traces |
| `meta.json` | Window, wave, status, image digests, export errors |

The window starts with a 10-minute clean baseline before the fault and ends after recovery.

**Labels.** Kept in a separate repository: the fault, its intensity, root-cause service, mechanism (the *family*),
the services expected to show symptoms, timings, and the SLO breaches seen during the hold.

**How many?** Episodes are recorded in waves. The dataset card lists the counts of each release.

| Wave | Faults | Planned | Recorded | Bundles (retries included) | Raised an alert (usable) | `no_effect` |
|---|---|---|---|---|---|---|
| 1 | 17 flags | 20 | 20 | 26 | 14 | 6 |
| 2 | 17 flags + 10 Chaos Mesh | 240 | 237 | 281 | 203 | 34 |

`no_effect` episodes are kept but marked unusable. Four usable wave-2 episodes (w02-0057, w02-0129, w02-0183,
w02-0209) miss one service's traces for part of the hold: Jaeger answered that query with a 500. Each lists the
gap under `export_errors` in its meta.json; the rest of the episode is complete. Three wave-2 items were never recorded: their jobs ran out of
time, and a third pass would have booted twenty clusters for three episodes. They are absent, not mislabeled.
In v1.0 the 217 usable episodes split 136 train, 14 validation and 67 test (18 seen, 19 unseen fault, 30 unseen
family).

**Faults.** 27 faults in 14 families:

- 17 feature flags shipped with the demo, served by flagd: error injection, an unreachable dependency, CPU
  saturation, GC pressure, memory leaks, a datastore out of memory, database lock contention, latency injection,
  queue backlogs, failed readiness probes, a slow LLM provider.
- 10 Chaos Mesh experiments, one template per family applied to several services: network delay, packet loss and
  memory stress.

Five more demo flags are in the catalog but not used: they are not failures, or backend telemetry cannot see them.
The catalog says why for each one.

**Is anything missing?** Episodes where the fault had no visible effect are excluded from the usable set, so the
benchmark does not contain "nothing is wrong" cases, apart from the clean baseline inside every window. Traces are
sampled (see above), as they would be in production.

**Splits.** `train`, `validation` and `test`, frozen in `bench/splits/v1.json`:

| Subset of test | What it holds | Why |
|---|---|---|
| `unseen_family` | Every episode of two held-out families: packet loss and memory pressure | Can the agent diagnose a kind of failure it never trained on? |
| `unseen_fault` | Every episode of one held-out fault in each family with three or more faults | Can it recognize a known kind of failure in a new place? |
| `seen` | 10% of the remaining episodes, by a salted hash of the episode id | In-distribution check |

10% of the remaining episodes go to validation, the rest to train. Assignment is a pure function of the ids and
a published salt. Once an episode has a split it never moves; held-out faults are picked from the catalog, not from
whatever happened to be recorded first. The public `splits.json` maps episodes to splits only; the subsets are
stored with the labels.

**Personal or sensitive data?** None. All traffic comes from the demo's synthetic load generator; user names,
emails and card numbers in the shop are fake.

## Collection process

**How was it collected?** By NightShift's recorder, on GitHub Actions runners (4 CPUs, 16 GB), up to 20 clusters in
parallel. For each episode it:

1. Checks that no fault is active and every service meets its SLOs.
2. Records a 10-minute clean baseline.
3. Injects the fault. A flag counts only once flagd serves the new value. A Chaos Mesh experiment counts only once
   Chaos Mesh reports it injected into every selected pod.
4. Holds it, polling health; the first SLO breach becomes the alert.
5. Reverts it, restarts the service where the damage outlives the fault, and waits for 3 clean health checks.
6. Exports the window and writes the bundle and its label.

An episode with no visible impact is retried once, then filed `no_effect`. A recording run that leaves the system
unhealthy stops, because everything recorded after it would be contaminated.

**Plans.** Each wave's list of faults, intensities and hold times is frozen before recording
(`bench/plans/wave-NN.json`), so a resumed or repeated run records the same episodes.

**Time frame.** December 2026, against the pinned versions in `VERSIONS.md`.

## Preprocessing and leakage guards

The bundle must not give the answer away. Before an episode is written:

- Every fault name is replaced with `<flag>` in every text field.
- Spans, log lines, metric series and image entries that mention the flag provider (flagd, OpenFeature, OFREP) or
  Chaos Mesh are dropped, along with attributes that record a flag's value.
- Kubernetes events written by an injector are dropped. **Version 1.0 missed this:** the 57 network-fault incidents
  kept a `PodNetworkChaos/<pod>` event that names the broken pod. The replay tools now drop these events from old
  bundles too, so anyone reading the raw `events.jsonl` of version 1.0 must filter them out.
- Configuration changes appear as `cfg-<hash> applied`, without the flag or its value.
- Chaos Mesh experiments live in their own namespace, which is not recorded.

A CI test replays every bundle through every tool and fails on any fault name or trace of an injector.

## Uses

**Intended.** Evaluating and training incident-response agents and root-cause-analysis methods; comparing classic
RCA baselines against LLM agents; studying evidence-grounded diagnosis.

**Not intended.** Claims about real production systems at large. One application, one cluster size and synthetic
load are a narrow slice of reality. Results here are evidence about this system, not a general SRE ability score.

**Grading.** `nightshift eval grade` reports accuracy over incidents with Wilson intervals (trials of one incident
are correlated, so the interval counts incidents), exact McNemar tests paired by incident, pass^k, evidence
precision, and accuracy per split and test subset.

## Distribution

Two private Hugging Face datasets: the bundles (`nightshift-bench`) and the labels (`nightshift-bench-labels`).
Releases are tags on both. The bundles are licensed CC BY 4.0. The code that produced them is MIT. The telemetry
describes the OpenTelemetry demo (Apache 2.0).

## Maintenance

The recorder, the catalog and every pinned version are in the repository, so anyone with a GitHub account can
record more episodes. New episodes join the frozen splits by the same rule. Changing a split assignment, a pinned
version or the leakage guards requires a new split version and a re-run of the published evaluations.

## Limitations

- **Labels are hidden, not secret.** The agent never sees them while it runs, but the wave plans and recording logs
  in the public repository name each episode's fault, for reproducibility. A model trained on that repository
  could have seen the answers.
- **One system.** Every incident is in the same shop, with the same topology. Service names repeat across
  episodes.
- **Single faults.** One fault per episode. Real incidents often have several interacting causes.
- **Synthetic load.** The demo's load generator, not real users. Some faults barely move the SLOs at this load, and
  those episodes end `no_effect`.
- **Sampling and window.** Spans are sampled, and the window is fixed around the fault. An agent never has to find
  the incident in a week of noise.
- **Alert-driven.** An episode is usable only when an SLO alert fired. Failures that cost money without breaching
  latency or error SLOs (a runaway AI agent, for one) are left out.
