# Pinned versions

Every result NightShift publishes is tied to these. Change one, then note the date and re-run the affected evals.

| Component | Version | Source |
|---|---|---|
| OpenTelemetry demo | 3.2.0 (released 2026-12-10) | github.com/open-telemetry/opentelemetry-demo |
| Helm chart `open-telemetry/opentelemetry-demo` | 0.43.1 (appVersion 3.2.0) | github.com/open-telemetry/opentelemetry-helm-charts |
| Helm chart `chaos-mesh` | 2.8.10 (sha256 `c0662f5b…2028`, checked in `infra/scripts/up.sh`) | charts.chaos-mesh.org |
| flagd | v0.19.0 (chart default) | ghcr.io/open-feature/flagd |
| Flag file (k8s) | `/app/data/demo.flagd.json` in the `flagd-ui` sidecar of `deploy/flagd` (= `/etc/flagd` in flagd) | chart values `components.flagd` |
| Flag file (compose) | `src/flagd/demo.flagd.json` in the demo repo, bind-mounted to `/etc/flagd` | demo `compose.yaml` |
| Span metrics | `traces_span_metrics_calls_total`, `traces_span_metrics_duration_milliseconds_bucket` | demo Grafana spanmetrics dashboard |
| k3s (cluster image) | `rancher/k3s:v1.37.3-k3s1` | `infra/k3d/cluster.yaml` |
| kubectl | v1.37.3 (sha256 checked) | `infra/scripts/install-tools.sh` |
| Helm | v3.22.2 (sha256 checked) | `infra/scripts/install-tools.sh` |
| k3d | v5.9.0 (sha256 checked) | `infra/scripts/install-tools.sh` |
| Python | ≥ 3.11 (developed on 3.13) | |
| MCP Python SDK (`mcp`) | 2.4.0 (`>=2.4,<3`) | github.com/modelcontextprotocol/python-sdk |
| joserfc (JWTs for obs-mcp) | 1.8.0 | the Authlib project; `authlib.jose` is deprecated in its favour |
| uvicorn | 0.58.0 | obs-mcp's HTTP server |
| LangGraph | 1.3.5, with `langgraph-checkpoint-sqlite` 3.2.0 | the agent graph and its checkpoints |
| OpenTelemetry SDK | 1.46.2 (OTLP/HTTP exporter 1.46.2) | agent spans, GenAI semantic conventions |
| llama.cpp | release v1.2.0 (build `b13368`, `llama-b13368-bin-ubuntu-x64.tar.gz`, sha256 checked) | `.github/workflows/eval.yml` |
| Qwen3-4B | `Qwen/Qwen3-4B-GGUF` at `bc640142`, `Qwen3-4B-Q4_K_M.gguf` (sha256 checked) | the base model (B2) |

## Changes to the stock demo

| Change | Why |
|---|---|
| `ad` container CPU limit 500m (`infra/helm/values-nightshift.yaml`) | `adHighCpu` only shows up as throttling with a CPU limit |
| `jaeger` memory limit 1500Mi, was 600Mi (`infra/helm/values-nightshift.yaml`) | OOM-killed on the first live run; the recorder needs traces for the whole episode |
| `cart` gRPC readiness probe on 8080, every 5s, 3 failures (`infra/helm/cart-readiness-patch.yaml`, applied by `up.sh`; the chart's schema only allows httpGet probes) | `failedReadinessProbe` fails cart's health check, but the chart defines no probe, so the flag had no effect (wave 1, w01-0004 twice) |
