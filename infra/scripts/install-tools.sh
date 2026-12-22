#!/usr/bin/env bash
# Install the pinned, checksum-verified kubectl, Helm and k3d into /usr/local/bin (x86_64 Linux).
# Used by bootstrap-vm.sh and by the live GitHub Actions workflows, so every machine runs the same versions.
# Usage: sudo bash infra/scripts/install-tools.sh
set -euo pipefail

KUBECTL_VERSION="v1.37.3"   # matches the k3s image pinned in infra/k3d/cluster.yaml
KUBECTL_SHA256="9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c"
HELM_VERSION="v3.22.2"
HELM_SHA256="ceb5ab7ba9f8e973a79c23fe68b5932dbf4f943cb2de0679aaf54e68794a9ffd"
K3D_VERSION="v5.9.0"
K3D_SHA256="06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0"

[[ $EUID -eq 0 ]] || { echo "run with sudo" >&2; exit 1; }
[[ "$(uname -m)" == "x86_64" ]] || { echo "this script pins x86_64 binaries; got $(uname -m)" >&2; exit 1; }

fetch_verified() {  # url sha256 dest
  local tmp; tmp="$(mktemp)"
  curl -fsSL --retry 3 "$1" -o "$tmp"
  echo "$2  $tmp" | sha256sum -c --quiet - || { echo "checksum mismatch for $1" >&2; rm -f "$tmp"; exit 1; }
  install -m 0755 "$tmp" "$3"; rm -f "$tmp"
}

echo "==> kubectl ${KUBECTL_VERSION}"
fetch_verified "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" "$KUBECTL_SHA256" /usr/local/bin/kubectl

echo "==> helm ${HELM_VERSION}"
tmpd="$(mktemp -d)"
curl -fsSL --retry 3 "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz" -o "$tmpd/helm.tgz"
echo "${HELM_SHA256}  $tmpd/helm.tgz" | sha256sum -c --quiet - || { echo "checksum mismatch for helm" >&2; exit 1; }
tar -xzf "$tmpd/helm.tgz" -C "$tmpd" && install -m 0755 "$tmpd/linux-amd64/helm" /usr/local/bin/helm
rm -rf "$tmpd"

echo "==> k3d ${K3D_VERSION}"
fetch_verified "https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-linux-amd64" "$K3D_SHA256" /usr/local/bin/k3d

/usr/local/bin/kubectl version --client | sed -n 1p
/usr/local/bin/helm version --short
/usr/local/bin/k3d version | sed -n 1p
