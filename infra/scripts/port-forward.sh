#!/usr/bin/env bash
# Forward flagd (OFREP), Prometheus and the shop's frontend-proxy to 127.0.0.1, using the ports in
# infra/envs.yaml. Runs in the foreground; Ctrl-C stops all forwards.
# Usage: infra/scripts/port-forward.sh staging|prod-sim
set -euo pipefail

ENV_NAME="${1:?usage: port-forward.sh staging|prod-sim}"
case "$ENV_NAME" in
  staging)  P=1 ;;
  prod-sim) P=2 ;;
  *) echo "unknown env: $ENV_NAME" >&2; exit 2 ;;
esac
CONTEXT="k3d-nightshift-${ENV_NAME}"
NS="otel-demo"

pids=()
forward() {  # svc local remote
  kubectl --context "$CONTEXT" -n "$NS" port-forward --address 127.0.0.1 "svc/$1" "$2:$3" >/dev/null &
  pids+=($!)
  echo "  $1 -> http://127.0.0.1:$2"
}
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT INT TERM

echo "==> forwarding ${ENV_NAME} (${CONTEXT})"
forward flagd          "${P}8016" 8016   # OFREP: what flagd actually serves
forward prometheus     "${P}9090" 9090
forward frontend-proxy "${P}8080" 8080   # shop, /grafana, /jaeger/ui, /feature (flagd-ui)
forward jaeger         "${P}6686" 16686  # Jaeger query API, direct (the recorder exports traces from it)
echo "Ctrl-C to stop."
wait
