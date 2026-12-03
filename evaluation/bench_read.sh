#!/usr/bin/env bash
# Diagnostic run of KafkaReadBench (read-only query) while the replayer sends RATE posts/s.
# Usage (repo root):  bash evaluation/bench_read.sh LABEL RATE [SECONDS] [extra key=value options...]
# Example:            bash evaluation/bench_read.sh read-127 300 60 bootstrap=127.0.0.1:9092
set -euo pipefail
LABEL="$1"; RATE="$2"; SECONDS_RUN="${3:-60}"; shift 3 || true
REPO="$(cd "$(dirname "$0")/.." && pwd)"; cd "$REPO"
mkdir -p evaluation/results
LOG="evaluation/results/batches_${LABEL}_${RATE}.log"
(cd spark && sbt -batch "runMain rumorradar.KafkaReadBench seconds=$SECONDS_RUN $*") > "$LOG" 2>&1 &
PID=$!
until grep -q "stream started" "$LOG"; do kill -0 $PID 2>/dev/null || { echo "exited early, see $LOG"; exit 1; }; sleep 1; done
.venv/Scripts/python producer/replayer.py --rate "$RATE" --duration "$((SECONDS_RUN - 5))" > "$LOG.replayer" 2>&1
wait $PID || true
grep ">>> file test" "$LOG" || true
.venv/Scripts/python evaluation/summarize_batches.py "$LOG" "$LABEL" "$RATE"
