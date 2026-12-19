#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
mkdir -p logs state

TARGET="${FAUCET_TARGET:-500}"
CONC="${FAUCET_CONCURRENCY:-12}"

while true; do
  node src/faucet-sniper.mjs --target "${TARGET}" --concurrency "${CONC}" 2>&1 | tee -a logs/sniper.log
  rc=${PIPESTATUS[0]}
  if [ "$rc" -eq 0 ]; then
    echo "[$(date -u +%FT%TZ)] [SUPERVISOR] Faucet sniper completed cleanly (exit 0). Stopping." | tee -a logs/sniper.log
    break
  fi
  echo "[$(date -u +%FT%TZ)] [SUPERVISOR] Faucet sniper exited with code ${rc}; restarting in 5s..." | tee -a logs/sniper.log
  sleep 5
done
