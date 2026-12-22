#!/usr/bin/env bash
# Prepare a GitHub-hosted ubuntu-24.04 runner for a live NightShift env: free disk, kernel settings,
# pinned kubectl/Helm/k3d. Usage: sudo bash infra/ci/setup-runner.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

echo "==> free disk (preinstalled SDKs the run doesn't use)"
df -h / | tail -1
rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/.ghcup \
       /opt/hostedtoolcache/CodeQL /usr/share/swift /usr/local/share/powershell
docker system prune -af >/dev/null
df -h / | tail -1

echo "==> kernel settings (OpenSearch, many pods on one node)"
sysctl -w vm.max_map_count=262144 fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576

bash infra/scripts/install-tools.sh
nproc; free -h | sed -n 1,2p
