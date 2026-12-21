# Week 3: replay backend, obs-mcp v0, deterministic analyzers

Week 3 turns recorded incidents into something an agent can investigate:

- the same tools over a live cluster or a recorded bundle;
- analyzers that turn raw telemetry into small facts it can cite;
- an MCP server that hands those facts out per tenant, behind OAuth.

## What was built

| Piece | What it does | Where |
|---|---|---|
| Replay backend | `BundleSource` (a bundle, frozen at its alert, never reads `labels/`) and `LiveSource` (the cluster, through the recorder's exporters and redactor) behind one `TelemetrySource` interface | `nightshift/replay/source.py` |
| Tools | 11 read tools: `get_alert`, `list_metrics`, `query_metric` (named metrics only, no free PromQL), `search_logs`, `error_traces`, `service_graph`, `recent_changes`, `top_anomalies`, `trace_critical_path`, `log_patterns`, `get_runbook` | `nightshift/replay/tools.py` |
| Evidence | Each fact has an `ev:<kind>:<service>:<signal>:<hash>` id, the query that produced it, and an HMAC-SHA256 signature bound to the tenant it was served to | `nightshift/evidence.py` |
| RED analyzer | Per-service request rate, error ratio, p95, CPU, memory, GC time, consumer lag and restarts. Robust z (median/MAD with floors) against a baseline that ends 6 minutes before the alert, plus a practical-size test. The onset comes from a least-squares change point | `nightshift/analyzers/red.py`, `stats.py` |
| First-anomaly order | Anomalous services in onset order, and those with no anomalous callee in the service graph (where a chain of symptoms bottoms out) | `first_anomaly_order` |
| Log templates | Masks ids, numbers, addresses, durations and quoted values, then flags WARN+ templates that are new or 5× more frequent | `nightshift/analyzers/logs.py` |
| Trace analyzer | Error origins: error spans with no erroring child, with traffic sources excluded. Slow operations: median against baseline per operation, splitting a slow call's time into inside and outside the callee | `nightshift/analyzers/traces.py` |
| Runbooks | Generic per-service runbooks (what it does, dependencies, usual failures, safe first moves). A test checks they never name a fault or the injection mechanism | `nightshift/replay/runbooks.yaml` |
| Token issuer | A local OAuth client-credentials issuer. It serves RS256 JWTs with one tenant, scopes, audience and a 15-minute expiry, plus RFC 8414 metadata and JWKS | `nightshift/obsmcp/tokens.py` |
| obs-mcp | An MCP server (official Python SDK 2.4) over Streamable HTTP. It checks signature, issuer, audience, expiry and tenant on every request and publishes protected-resource metadata. `obs:read`, `obs:propose` and `obs:execute` scopes gate the tools, and tools outside a token's scopes are not even listed. The tenant comes only from the token. Evidence is signed and kept in a per-tenant ledger for the judge | `nightshift/obsmcp/server.py` |
| CLI | `nightshift mcp clients`, `nightshift mcp serve`, `nightshift mcp triage <episode>` | `nightshift/cli.py` |

## Acceptance

> "Same tool calls return identical results live vs replay; cross-tenant tests return nothing."

Both are tests in CI (`tests/test_obsmcp.py`, `tests/test_replay.py`). They run a real obs-mcp server over HTTP
with three tenants:

- **replay:A**: a recorded incident where payment fails.
- **replay:B**: a recorded incident where cart fails. It has its own extra service, trace ids, log words and config id.
- **staging**: A's telemetry, read live through `LiveSource`.

| Check | Result |
|---|---|
| 17 tool calls, replay:A vs staging over MCP | identical, once the tenant-bound signatures are removed. This includes the analysis tools on data with a real incident in it |
| The same 17 calls, twice | byte-identical |
| Tenant A calling every read tool, including by-name probes for B's services | no B service, trace id, log word or config id anywhere; every probe returns zero rows |
| A client allowed `replay:*` | still gets one tenant per token, and sees only that tenant's data |
| A's evidence | verifies for A, fails for B; B cannot cite it in a proposal; A cannot execute B's proposals |
| A read-only token | sees exactly the 11 read tools; `propose_action` and `execute_action` answer "Unknown tool" |
| Wrong audience, expired, signed by another key, unknown tenant, not a JWT | 401 |
| Issuer | refuses a wrong secret, an unknown scope, a scope the client lacks, and a tenant the client lacks |
| Tool schemas | every tool takes an object; none has a tenant parameter |

## On real incidents (wave 1)

These are all 14 wave-1 episodes that fired an alert, replayed at the moment of the alert. The sealed labels
were read only by the scoring script, never by the tools.

| Episode | Fault | Root cause | Rank in `top_anomalies` | No anomalous callee | First error origin |
|---|---|---|---|---|---|
| w01-0002 | productCatalogLockContention | product-catalog | 3 | ✓ | frontend-proxy |
| w01-0003 | valkeyMemoryPressure | cart | 2 | ✓ | cart |
| w01-0005 | productCatalogFailure | product-catalog | 3 | ✓ | product-catalog |
| w01-0007 | adFailure | ad | 1 | ✓ | ad |
| w01-0009 | paymentFailure | payment | 2 | ✓ | frontend-proxy |
| w01-0010 | intlShippingSlowdown | shipping | not found | ✗ | none |
| w01-0011 | imageSlowLoad | frontend-proxy | 1 | ✓ | none |
| w01-0012 | paymentUnreachable | checkout | 1 | ✓ | checkout |
| w01-0013 | kafkaConsumerDead | fraud-detection | 1 | ✓ | none |
| w01-0014 | recommendationCacheFailure | recommendation | 1 | ✓ | none |
| w01-0015 | cartFailure | cart | 2 | ✓ | cart |
| w01-0016 | kafkaQueueProblems | fraud-detection | 2 | ✓ | none |
| w01-0017 | adManualGc | ad | 1 | ✓ | ad |
| w01-0019 | adHighCpu | ad | 1 | ✓ | none |

- The root cause is the top anomalous service in **7/14** incidents and in the top 3 for **13/14**.
- It is among the services with no anomalous callee in **13/14**.
- Across all 14 episodes the tools served 116 evidence items, and **0** tool outputs contained a fault name or a
  mention of the injection mechanism.
- Every tool together takes 0.2 to 0.5 s per episode.

The analyzers point at the right place; they do not name the cause. Deciding between the top three candidates
is the agent's job, and later the judge's.

## What we learned

- **At the alert, the incident is one or two points old.** The alert fires at the first breach of a 5-minute
  rate window. In paymentFailure, checkout's error ratio was exactly 0 until 24 s before the alert. A
  2.5-minute incident window averaged that away and found almost nothing. The analyzer now compares the mean
  of the last two (fresh) points with a baseline that ends 6 minutes earlier.
- **Draining traffic is the signal for a dead consumer.** When fraud-detection stops consuming, its rate fades
  through the 5-minute window and reaches a z of only about 3.5 by the alert. Losing three quarters of a
  service's traffic now counts on its own, at a lower z.
- **The users are never the origin.** Load-generator and the browser's client spans error whenever anything
  below them does. They also look like origins when the callee's span was not sampled, so they are excluded.
- **Slow requests were being sampled away.** Bundles keep every error span but only 1 in 10 OK spans. In
  intlShippingSlowdown only some checkouts were slow (5 s), and none of the slow shipping calls made it into
  the bundle, so no tool could see where the time went. From wave 2, the recorder also keeps **every span of
  1 s or more**. Wave 1 bundles stay as recorded.
- **Envoy timeouts look like origins.** In the lock-contention and payment episodes, half the error chains
  start at frontend-proxy. Envoy gives up (504) while the call below it is still running, so the slow-
  operation analysis is the one that finds product-catalog there.
- **Evidence ids are content hashes, so tenants can share one.** Two incidents in which checkout's errors rose
  the same way produce the same id. Each tenant holds its own copy, signed for it. The judge checks the
  signature for the citing tenant, so a copied fact fails.

## Decisions

- **Small in-house analyzers instead of ruptures and Drain3.** Week 3 needs a single change point per
  series (one least-squares split) and one-pass log templating. Both take a few dozen lines, are
  deterministic, and add no dependency, and determinism is what the replay acceptance depends on. If wave 2
  shows that one split is not enough, ruptures can come in then.
- **joserfc for JWTs.** Authlib's own `authlib.jose` is deprecated in favour of joserfc, which is from the same
  project and installs with it.
- **Tools return canonical JSON strings.** The server controls serialization, so the same call gives the same
  bytes whatever the SDK does with structured output.
- **Write tools exist, but do nothing on replay tenants.** `propose_action` must cite evidence this server
  served to the same tenant. On a replay tenant, `execute_action` only records the action for the bench to
  grade; live execution comes with the policy engine and approval gate (week 6).

## Not done yet

- A live-vs-replay check on a real cluster. The test uses the recorder's exporters over fakes; the real one
  needs a k3d run and comes with the week-4 agent run.
- Week-1 leftovers: per-fault screenshots, and tightening thresholds in `slo.yaml`.

## Run it

```bash
nightshift mcp triage w01-0012 --bundles bench/out           # the evidence for one episode, no server
nightshift mcp clients                                       # .nightshift/mcp-clients.yaml + its secret (gitignored)
nightshift mcp serve --bundles bench/out                     # http://127.0.0.1:8765/mcp, one tenant per episode
curl -s -X POST http://127.0.0.1:8765/oauth/token -d grant_type=client_credentials -d client_id=agent \
  --data-urlencode "client_secret=$(cat .nightshift/mcp-clients.yaml.secret)" -d tenant=replay:w01-0012 \
  -d scope=obs:read -d resource=http://127.0.0.1:8765/mcp
```
