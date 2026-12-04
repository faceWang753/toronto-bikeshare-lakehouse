#!/usr/bin/env bash
# Run the pipeline against the live feed for a fixed time, restarting any
# service that exits, then stop it cleanly so the sink flushes its last batch.
#
# Usage: bash scripts/collect.sh MINUTES
set -euo pipefail

minutes=${1:?usage: collect.sh MINUTES}
max_restarts=${MAX_RESTARTS:-20}
deadline=$(($(date +%s) + minutes * 60))
restarts=0

trap 'make stop' EXIT
make run

while [ "$(date +%s)" -lt "$deadline" ]; do
  sleep 60
  for s in producer sink reference; do
    pid_file="data/pids/$s.pid"
    if ! kill -0 "$(cat "$pid_file" 2>/dev/null)" 2>/dev/null; then
      restarts=$((restarts + 1))
      echo "::warning::$s exited; restarting it (restart $restarts of $max_restarts)"
      tail -n 20 "data/logs/$s.log" || true
      nohup python -m "bikeshare.$s" >> "data/logs/$s.log" 2>&1 &
      echo $! > "$pid_file"
    fi
  done
  if [ "$restarts" -gt "$max_restarts" ]; then
    echo "::error::too many restarts; stopping early"
    exit 1
  fi
done

echo "collected for $minutes minutes with $restarts restarts"
