# Running NightShift live

Live mode runs the OpenTelemetry demo on a k3d cluster. One env needs about 16 GB RAM, 4 CPUs and roughly 20 GB of
free disk. Everything else (tests, replays, the agent against recorded episodes) runs on any laptop.

## Option 1: GitHub Actions (recording and nightly runs)

Standard runners for public repositories have 4 CPUs, 16 GB RAM and 14 GB SSD, with jobs of up to 6 hours. That
fits one env with OpenSearch disabled, after deleting the preinstalled SDKs the image ships with to free disk.

Workflows:

- `live-chaos.yml`: a live chaos cycle (`infra/scripts/run-chaos-cycle.sh staging`). Start it from the
  Actions tab, or `gh workflow run live-chaos.yml -f hold=180`. Health snapshots, the cycle log, the ground-truth
  labels and cluster diagnostics are uploaded as an artifact, pass or fail, and summarised on the run page.
- `record-bench.yml`: up to 20 parallel jobs recording NightShift-Bench episodes and pushing them to Hugging Face
- `push-bench.yml`: uploads a wave that was recorded as workflow artifacts only

## Option 2: GitHub Codespaces (interactive debugging)

Use a **4-core (16 GB)** machine type. Then, inside the codespace:

```bash
curl -s https://raw.githubusercontent.com/k3d-io/k3d/main/install.sh | TAG=v5.9.0 bash
curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | DESIRED_VERSION=v3.22.2 bash
infra/scripts/up.sh staging
infra/scripts/port-forward.sh staging   # forward port 18080 in the Ports tab to open Grafana and Jaeger
```

Codespaces count included hours per core, so a 4-core machine uses them 4× faster. Stop the codespace when you
finish.

## Option 3: Any Linux machine with 16 GB RAM

On a fresh Ubuntu 24.04 (x86_64) machine:

```bash
sudo bash infra/scripts/bootstrap-vm.sh   # Docker + pinned, checksum-verified kubectl, Helm, k3d; sysctls
# log out and back in (docker group), then:
mkdir -p runs && tmux new -d -s chaos 'bash infra/scripts/run-chaos-cycle.sh staging 2>&1 | tee runs/chaos.log'
tail -f runs/chaos.log
```

Over SSH, reach Grafana with a tunnel: `ssh -N -L 18080:127.0.0.1:18080 user@host`, then open
http://127.0.0.1:18080/grafana.

## What `run-chaos-cycle.sh` does

1. Creates the cluster and installs the demo (`up.sh`).
2. Sets up the Python env and runs the tests.
3. Starts the port-forwards and validates the fault catalog against the live flagd config.
4. Waits for three clean health checks in a row (up to about 30 minutes). If the baseline never turns clean, it stops
   and keeps the health readings in `runs/` so the thresholds in `slo.yaml` can be calibrated.
5. Runs the 5-fault cycle and copies the ground-truth log to `runs/chaos-<env>/`.
