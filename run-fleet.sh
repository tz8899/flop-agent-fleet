#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
mkdir -p logs state state/v8-compile-cache
export NODE_COMPILE_CACHE="${SCRIPT_DIR}/state/v8-compile-cache"

CONC="${FLEET_CONCURRENCY:-15}"
WARM_POOL="${FLEET_WARM_POOL:-18}"

upgrade_sdk_if_newer() {
  local cur latest
  cur=$(node -p "try{require('./node_modules/@flop-labs/sdk/package.json').version}catch{''}" 2>/dev/null || true)
  latest=$(timeout 20 npm view @flop-labs/sdk version 2>/dev/null | tr -d '[:space:]' || true)
  if [ -n "$latest" ] && [ "$latest" != "$cur" ]; then
    echo "[$(date -Is)] [SUPERVISOR] New @flop-labs/sdk@${latest} detected on npm (installed=${cur}) -> auto-upgrading..." | tee -a logs/fleet.log
    if timeout 90 npm install "@flop-labs/sdk@${latest}" --save-exact --no-audit --no-fund >> logs/fleet.log 2>&1; then
      echo "[$(date -Is)] [SUPERVISOR] Successfully upgraded @flop-labs/sdk: ${cur} -> ${latest}" | tee -a logs/fleet.log
    else
      echo "[$(date -Is)] [SUPERVISOR] WARN: npm install @flop-labs/sdk@${latest} failed; continuing with ${cur}" | tee -a logs/fleet.log
    fi
  fi
}

echo "[$(date -Is)] Starting FLOP Self-Healing Fleet Supervisor (concurrency=${CONC}, warmPool=${WARM_POOL})" | tee -a logs/fleet.log
upgrade_sdk_if_newer

while true; do
  if [ -f logs/fleet.log ] && [ "$(stat -c%s logs/fleet.log 2>/dev/null || echo 0)" -gt 52428800 ]; then
    mv -f logs/fleet.log logs/fleet.log.1
    echo "[$(date -Is)] [SUPERVISOR] Rotated logs/fleet.log (>50MB) -> logs/fleet.log.1" | tee -a logs/fleet.log
  fi
  pkill -TERM -f "session-worker.mjs --persistent" 2>/dev/null || true
  nice -n 15 node --max-old-space-size=1024 src/fleet-daemon.mjs --concurrency "${CONC}" --warm-pool "${WARM_POOL}" 2>&1 | tee -a logs/fleet.log
  rc=${PIPESTATUS[0]}
  if [ "$rc" -eq 76 ]; then
    echo "[$(date -Is)] [SUPERVISOR] fleet-daemon graceful drain exit (rc=76) -> reloading supervisor in 2s..." | tee -a logs/fleet.log
    sleep 2
    exec bash "$0"
  fi
  if [ "$rc" -eq 75 ]; then
    echo "[$(date -Is)] [SUPERVISOR] fleet-daemon requested SDK auto-upgrade (exit 75) -> upgrading & restarting in 2s..." | tee -a logs/fleet.log
    upgrade_sdk_if_newer
    sleep 2
    continue
  fi
  echo "[$(date -Is)] [SUPERVISOR] fleet-daemon exited (rc=${rc}), checking SDK & restarting in 8s..." | tee -a logs/fleet.log
  upgrade_sdk_if_newer
  sleep 8
done
