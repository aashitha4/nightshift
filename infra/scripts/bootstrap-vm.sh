#!/usr/bin/env bash
# One-time setup of a fresh Ubuntu 24.04 (x86_64) machine with 16 GB RAM or more, for NightShift live mode.
# Installs Docker (Ubuntu package), plus pinned and checksum-verified kubectl, Helm and k3d, and Python
# tooling. Safe to re-run.
# Usage: sudo bash infra/scripts/bootstrap-vm.sh
set -euo pipefail

KUBECTL_VERSION="v1.37.3"   # matches the k3s image pinned in infra/k3d/cluster.yaml
KUBECTL_SHA256="9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c"
HELM_VERSION="v3.22.2"
HELM_SHA256="ceb5ab7ba9f8e973a79c23fe68b5932dbf4f943cb2de0679aaf54e68794a9ffd"
K3D_VERSION="v5.9.0"
K3D_SHA256="06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0"

[[ $EUID -eq 0 ]] || { echo "run with sudo" >&2; exit 1; }
[[ "$(uname -m)" == "x86_64" ]] || { echo "this script pins x86_64 binaries; got $(uname -m)" >&2; exit 1; }
TARGET_USER="${SUDO_USER:-$(logname 2>/dev/null || echo root)}"

echo "==> apt packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q docker.io curl ca-certificates tmux git jq python3 python3-venv python3-pip
systemctl enable --now docker
usermod -aG docker "$TARGET_USER"

fetch_verified() {  # url sha256 dest
  local tmp; tmp="$(mktemp)"
  curl -fsSL "$1" -o "$tmp"
  echo "$2  $tmp" | sha256sum -c --quiet - || { echo "checksum mismatch for $1" >&2; rm -f "$tmp"; exit 1; }
  install -m 0755 "$tmp" "$3"; rm -f "$tmp"
}

echo "==> kubectl ${KUBECTL_VERSION}"
fetch_verified "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" "$KUBECTL_SHA256" /usr/local/bin/kubectl

echo "==> helm ${HELM_VERSION}"
tmpd="$(mktemp -d)"
curl -fsSL "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz" -o "$tmpd/helm.tgz"
echo "${HELM_SHA256}  $tmpd/helm.tgz" | sha256sum -c --quiet -
tar -xzf "$tmpd/helm.tgz" -C "$tmpd" && install -m 0755 "$tmpd/linux-amd64/helm" /usr/local/bin/helm
rm -rf "$tmpd"

echo "==> k3d ${K3D_VERSION}"
fetch_verified "https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-linux-amd64" "$K3D_SHA256" /usr/local/bin/k3d

echo "==> kernel settings for OpenSearch and ~60 pods per node"
cat >/etc/sysctl.d/90-nightshift.conf <<'EOF'
vm.max_map_count = 262144
fs.inotify.max_user_instances = 1024
fs.inotify.max_user_watches = 1048576
EOF
sysctl --system >/dev/null

echo
kubectl version --client | head -1
helm version --short
k3d version | head -1
docker --version
echo
echo "Done. Log out and back in (or run 'newgrp docker') so $TARGET_USER can use docker without sudo."
