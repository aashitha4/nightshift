# Week 1 log: target system and chaos orchestrator

Fill this in from real runs. It becomes the "how the bench was built" section of the final README.

## Machine

| | |
|---|---|
| Where | (GitHub Actions runner / Codespace / other machine) |
| vCPU / RAM | |
| Date | |
| Envs running | staging / prod-sim |

## Baseline calibration (no faults, after ≥ 10 min of load)

Run `nightshift chaos health --env staging` three times, a few minutes apart.

| Service | error ratio (runs 1/2/3) | p95 ms (runs 1/2/3) | threshold set in slo.yaml |
|---|---|---|---|
| frontend | | | |
| frontend-proxy | | | |
| checkout | | | |
| cart | | | |
| payment | | | |
| product-catalog | | | |
| recommendation | | | |
| ad | | | |
| shipping | | | |
| currency | | | |

## Acceptance run: `nightshift chaos cycle --env staging`

| Flag | Variant | Status | Recovery (s) | Where it showed up (panel / trace) | Screenshot |
|---|---|---|---|---|---|
| adFailure | on | | | | |
| paymentFailure | 50% | | | | |
| productCatalogLockContention | on | | | | |
| kafkaQueueProblems | 3sec | | | | |
| imageSlowLoad | 5sec | | | | |

Result: _/5 completed and back to a clean baseline.

## Findings to carry forward

- valkeyMemoryPressure: recovers without restart? (yes/no → update faults.yaml)
- Faults that took longer than expected to show or clear:
- Anything that surprised you (these become interview stories):
