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

## Findings to carry forward

- valkeyMemoryPressure: recovers without restart? (yes/no → update faults.yaml). Not tested yet.
- Faults that took longer than expected to show or clear: recovery time is mostly the 5-minute health window
  draining (paymentFailure 210 s, productCatalogLockContention 240 s, imageSlowLoad 180 s).
- **adFailure never tripped the health check**, not even right after revert, although `ad` is watched and the
  5-minute window covered the whole fault. Find out whether its errors reach `ad`'s server spans (gRPC status) or
  only show on the frontend side, before recording it for the bench.
- **Jaeger was OOM-killed** once (chart default 600Mi, 25000 in-memory traces), losing stored traces. Limit
  raised to 1500Mi in `infra/helm/values-nightshift.yaml`.
- Thresholds are still the defaults. Healthy p95 is under 50 ms for most services, so they can be tightened
  per service after a few more runs.
- Anything that surprised you (these become interview stories):
