#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

echo "Starting TGDB (port 8080) and TGDB Marketplace (port 3000)..."
./tgdb &
TGDB_PID=$!

cleanup() {
  echo ""
  echo "Stopping Marketplace and TGDB gracefully..."
  kill -TERM "${MKT_PID:-}" 2>/dev/null || true
  kill -TERM "$TGDB_PID" 2>/dev/null || true
  wait "${MKT_PID:-}" 2>/dev/null || true
  wait "$TGDB_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

./marketplace &
MKT_PID=$!

wait "$MKT_PID" "$TGDB_PID"
