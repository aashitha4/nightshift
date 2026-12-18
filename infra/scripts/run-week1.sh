#!/usr/bin/env bash
# Week-1 acceptance run, end to end, on any Linux machine with 16 GB RAM. Over SSH, start it in tmux:
#   tmux new -d -s week1 'bash infra/scripts/run-week1.sh staging 2>&1 | tee runs/week1.log'
# Steps: cluster + demo -> port-forwards -> wait for a clean baseline -> health snapshots -> 5-fault cycle.
set -euo pipefail

ENV_NAME="${1:-staging}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="${ROOT}/runs/week1-${ENV_NAME}"
mkdir -p "$OUT"
cd "$ROOT"

echo "==> [1/5] cluster and demo ($(date -u +%FT%TZ))"
bash infra/scripts/up.sh "$ENV_NAME"

echo "==> [2/5] python env"
if [[ ! -x .venv/bin/nightshift ]]; then
  python3 -m venv .venv
  .venv/bin/pip install -q -e ".[dev]"
fi
NS=.venv/bin/nightshift
.venv/bin/pytest -q

echo "==> [3/5] port-forwards"
bash infra/scripts/port-forward.sh "$ENV_NAME" >"$OUT/port-forward.log" 2>&1 &
PF_PID=$!
trap 'kill $PF_PID 2>/dev/null || true' EXIT
case "$ENV_NAME" in staging) P=1 ;; prod-sim) P=2 ;; esac
for _ in $(seq 1 60); do
  curl -fs "http://127.0.0.1:${P}9090/-/ready" >/dev/null 2>&1 && break
  sleep 5
done
$NS chaos validate --env "$ENV_NAME"
$NS chaos status --env "$ENV_NAME" | tee "$OUT/status-before.txt"

echo "==> [4/5] waiting for a clean baseline (load generator needs a few minutes to warm up)"
clean=0
for i in $(seq 1 30); do   # up to ~30 min
  if $NS chaos health --env "$ENV_NAME" >"$OUT/health-$(printf %02d "$i").txt" 2>&1; then
    clean=$((clean + 1))
    echo "  check $i: CLEAN (${clean}/3 in a row)"
    [[ $clean -ge 3 ]] && break
  else
    clean=0
    echo "  check $i: not clean: $(grep -v '^$' "$OUT/health-$(printf %02d "$i").txt" | tail -1)"
  fi
  sleep 60
done
if [[ $clean -lt 3 ]]; then
  echo "✗ baseline never became clean. Inspect $OUT/health-*.txt and calibrate nightshift/chaos/slo.yaml." >&2
  exit 1
fi

echo "==> [5/5] week-1 cycle: 5 faults"
set +e
$NS chaos cycle --env "$ENV_NAME" --hold "${HOLD:-180}" ${FLAGS:+--flags "$FLAGS"} | tee "$OUT/cycle.txt"
code=${PIPESTATUS[0]}
set -e
$NS chaos labels | tee "$OUT/labels-summary.txt"
cp bench/labels/ground_truth.jsonl "$OUT/" 2>/dev/null || true
echo "==> finished $(date -u +%FT%TZ), exit $code. Results in $OUT"
exit "$code"
