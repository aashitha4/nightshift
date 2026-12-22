#!/usr/bin/env bash
# One-time setup of a fresh Ubuntu 24.04 (x86_64) machine with 16 GB RAM or more, for NightShift live mode.
# Installs Docker (Ubuntu package), the pinned tools from install-tools.sh, and Python
# tooling. Safe to re-run.
# Usage: sudo bash infra/scripts/bootstrap-vm.sh
set -euo pipefail

[[ $EUID -eq 0 ]] || { echo "run with sudo" >&2; exit 1; }
[[ "$(uname -m)" == "x86_64" ]] || { echo "this script pins x86_64 binaries; got $(uname -m)" >&2; exit 1; }
TARGET_USER="${SUDO_USER:-$(logname 2>/dev/null || echo root)}"

echo "==> apt packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q docker.io curl ca-certificates tmux git jq python3 python3-venv python3-pip
systemctl enable --now docker
usermod -aG docker "$TARGET_USER"

echo "==> kubectl, helm, k3d (pinned)"
bash "$(dirname "$0")/install-tools.sh"

echo "==> kernel settings for OpenSearch and ~60 pods per node"
cat >/etc/sysctl.d/90-nightshift.conf <<'EOF'
vm.max_map_count = 262144
fs.inotify.max_user_instances = 1024
fs.inotify.max_user_watches = 1048576
EOF
sysctl --system >/dev/null

echo
kubectl version --client | sed -n 1p
helm version --short
k3d version | sed -n 1p
docker --version
echo
echo "Done. Log out and back in (or run 'newgrp docker') so $TARGET_USER can use docker without sudo."
