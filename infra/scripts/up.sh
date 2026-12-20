#!/usr/bin/env bash
# Create a k3d cluster for one NightShift env and install the OpenTelemetry demo into it.
# Usage: infra/scripts/up.sh staging|prod-sim
# Needs: docker, k3d, kubectl, helm. Budget about 6-8 GB RAM per env.
set -euo pipefail

ENV_NAME="${1:?usage: up.sh staging|prod-sim}"
case "$ENV_NAME" in staging|prod-sim) ;; *) echo "unknown env: $ENV_NAME" >&2; exit 2 ;; esac

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CLUSTER="nightshift-${ENV_NAME}"
CONTEXT="k3d-${CLUSTER}"
NAMESPACE="otel-demo"
CHART_VERSION="0.43.1"   # demo 3.2.0; keep in sync with VERSIONS.md

if ! k3d cluster list -o json | grep -q "\"name\": *\"${CLUSTER}\""; then
  echo "==> creating k3d cluster ${CLUSTER}"
  k3d cluster create "${CLUSTER}" --config "${ROOT}/infra/k3d/cluster.yaml"
else
  echo "==> cluster ${CLUSTER} already exists"
fi

helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm repo update open-telemetry >/dev/null

echo "==> installing opentelemetry-demo ${CHART_VERSION} into ${CONTEXT}/${NAMESPACE}"
helm upgrade --install shop open-telemetry/opentelemetry-demo \
  --kube-context "${CONTEXT}" \
  --namespace "${NAMESPACE}" --create-namespace \
  --version "${CHART_VERSION}" \
  --values "${ROOT}/infra/helm/values-nightshift.yaml" \
  --wait --timeout 20m

echo "==> cart readiness probe (infra/helm/cart-readiness-patch.yaml)"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" patch deploy cart \
  --patch-file "${ROOT}/infra/helm/cart-readiness-patch.yaml"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" rollout status deploy/cart --timeout=5m

echo "==> pods"
kubectl --context "${CONTEXT}" -n "${NAMESPACE}" get pods
echo
echo "Next: infra/scripts/port-forward.sh ${ENV_NAME}   then   nightshift chaos health --env ${ENV_NAME}"
