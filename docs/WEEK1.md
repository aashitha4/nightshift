# Week 1 log: target system and chaos orchestrator

First live run: [live-week1 workflow, run 50234341898](https://github.com/aashitha4/nightshift/actions/runs/50234341898) (artifact `week1-staging-50234341898`, kept 30 days).
It becomes the "how the bench was built" section of the final README.

## Machine

| | |
|---|---|
| Where | GitHub Actions runner, `ubuntu-24.04` |
| vCPU / RAM | 4 / 16 GB; the cluster used ~7.3 GB (45 %) at the end of the run |
| Date | 18 Dec 2026 (whole job ~36 min) |
| Envs running | staging |

## Baseline calibration (no faults, after ≥ 10 min of load)

Run `nightshift chaos health --env staging` three times, a few minutes apart. Below: the three clean checks in a row
(checks 8–10, one minute apart) that let the cycle start. "—" = no error spans in the window, i.e. zero errors.
The first 7 checks were not clean: no span metrics yet, then a warm-up period with checkout at a 37–43 % error
ratio and frontend p95 up to 15 s.

| Service | error ratio (runs 1/2/3) | p95 ms (runs 1/2/3) | threshold set in slo.yaml |
|---|---|---|---|
| frontend | 0 / 0 / 0 | 44 / 43 / 44 | 0.02 / 1500 (default) |
| frontend-proxy | 0 / 0 / 0 | 46 / 45 / 46 | 0.02 / 1500 (default) |
| checkout | 0 / 0 / 0 | 330 / 48 / 48 | 0.02 / 1500 (default) |
| cart | — / — / — | 6 / 5 / 5 | 0.02 / 1500 (default) |
| payment | — / — / — | 36 / 2 / 2 | 0.02 / 1500 (default) |
| product-catalog | — / — / — | 41 / 41 / 42 | 0.02 / 1500 (default) |
| recommendation | 0 / 0 / 0 | 41 / 39 / 39 | 0.02 / 1500 (default) |
| ad | — / — / — | 8 / 7 / 7 | 0.02 / 1500 (default) |
| shipping | — / — / — | 8 / 8 / 7 | 0.02 / 1500 (default) |
| currency | — / — / — | 2 / 2 / 2 | 0.02 / 1500 (default) |

## Acceptance run: `nightshift chaos cycle --env staging`

| Flag | Variant | Status | Recovery (s) | Where it showed up (panel / trace) | Screenshot |
|---|---|---|---|---|---|
| adFailure | on | completed | 0 | not seen by the health check (see findings) | |
| paymentFailure | 50% | completed | 210 | payment and checkout error ratio up to ~0.87 | |
| productCatalogLockContention | on | completed | 240 | product-catalog, frontend, recommendation: errors 3–17 %, p95 2.2–4.1 s | |
| kafkaQueueProblems | 3sec | completed | 0 | not on the user path; check consumer lag panels | |
| imageSlowLoad | 5sec | completed | 180 | frontend-proxy p95 3.5–4.8 s | |

Result: **5/5 completed and back to a clean baseline.** Screenshots per fault still to do.

Run 2 (same 5 faults, with the end-of-hold impact check): **5/5 completed**, impact visible for 4/5.

| Flag | Recovery (s) | Impact at end of hold |
|---|---|---|
| adFailure | 255 | ad error ratio 0.066 |
| paymentFailure | 300 | payment and checkout error ratio 0.098 |
| productCatalogLockContention | 300 | product-catalog p95 4.4 s; recommendation errors 14 %, p95 4.0 s |
| kafkaQueueProblems | 0 | **not visible** (no SLO covers fraud-detection) |
| imageSlowLoad | 180 | frontend-proxy p95 4.5 s |

Run 3 ([50247754294](https://github.com/aashitha4/nightshift/actions/runs/50247754294)), after adding the
fraud-detection consumer signal and the `no_effect` status: **5/5 completed, impact visible for 5/5**, no retries
needed, no pod restarts.

| Flag | Recovery (s) | Impact at end of hold |
|---|---|---|
| adFailure | 285 | ad error ratio 0.069 |
| paymentFailure | 240 | checkout 0.31, payment 0.29 error ratio |
| productCatalogLockContention | 240 | product-catalog errors 3.9 %; frontend p95 2.5 s |
| kafkaQueueProblems | 60 | fraud-detection consumer p95 4.8 s (healthy: 90–150 ms) |
| imageSlowLoad | 180 | frontend-proxy p95 4.8 s |

## Findings to carry forward

- valkeyMemoryPressure: recovers without restart? (yes/no → update faults.yaml). Not tested yet.
- Faults that took longer than expected to show or clear: recovery time is mostly the 5-minute health window
  draining (paymentFailure 210 s, productCatalogLockContention 240 s, imageSlowLoad 180 s).
- **adFailure never tripped the health check in run 1.** Run 2 ([50241170674](https://github.com/aashitha4/nightshift/actions/runs/50241170674))
  added an impact check at the end of each hold and saved Prometheus and log evidence. What it showed:
  - The errors do reach the metrics: `oteldemo.AdService/GetAds` server spans had 9 `STATUS_CODE_ERROR`, matching
    the 9 "GetAds Failed" log lines, and the impact check saw ad at a 6.6 % error ratio.
  - The ad service resolved flags over RPC only **5 times in the whole run**, although every GetAds call evaluates
    3 flags. It serves flags from a local cache and relies on flagd's event stream to invalidate it, and that
    stream errored 4 times (`flagd.evaluation.v2.Service/EventStream`, `STATUS_CODE_ERROR`).
  - Most likely cause for run 1 (not proven, since run 1 kept no logs): the stream was down when the flag
    changed, so ad kept serving the cached "off". The orchestrator's OFREP check proves what **flagd** serves,
    not what each **service** has applied.
  - Low volume adds noise: ad only gets ~0.3 requests/s, so a 3-minute fault produces ~6 errors on average.
  - The impact check now catches this case: such an episode is logged and labelled `impact_visible: false`.
    The week-2 recorder should treat it as `no_effect` (retry or drop it), and longer holds or more load on ad
    would make the signal steadier.
- **kafkaQueueProblems was invisible to the SLOs** in run 2: fraud-detection is a Kafka consumer with no server
  spans. Fixed: `slo.yaml` now measures it on its `process orders` consumer spans (run 3: p95 4.8 s while on).
  Prometheus also has Kafka lag metrics (`kafka_consumer_records_lag`, `kafka_consumer_group_lag_ratio`, …),
  a second signal for the week-2 recorder.
- Faults with no visible impact now end `no_effect` and are retried once. Not exercised live yet: every fault
  in run 3 showed on the first attempt.
- Recovery times in run 2 were 180–300 s for every visible fault: that is the 5-minute health window draining.
- **Jaeger was OOM-killed** once in run 1 (chart default 600Mi, 25000 in-memory traces), losing stored traces.
  Limit raised to 1500Mi in `infra/helm/values-nightshift.yaml`. Run 2: no restarts, 405Mi in use at the end.
- Thresholds are still the defaults. Healthy p95 is under 50 ms for most services, so they can be tightened
  per service after a few more runs.
- Anything that surprised you (these become interview stories):
