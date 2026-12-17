#!/usr/bin/env bash
# Delete the k3d cluster for one env (all data in it is lost; recordings live elsewhere).
# Usage: infra/scripts/down.sh staging|prod-sim
set -euo pipefail
ENV_NAME="${1:?usage: down.sh staging|prod-sim}"
case "$ENV_NAME" in staging|prod-sim) ;; *) echo "unknown env: $ENV_NAME" >&2; exit 2 ;; esac
k3d cluster delete "nightshift-${ENV_NAME}"
