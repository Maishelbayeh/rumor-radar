#!/usr/bin/env bash
# Batch-duration benchmark: run Q1 + Q2 together (RunAll) for SECONDS while the replayer sends RATE posts/s,
# then summarize the micro-batch durations of each query (first 3 non-empty batches = JVM warm-up, ignored).
#
# Usage (from the repo root, Kafka + MongoDB running, index built):
#   bash evaluation/bench_batches.sh LABEL RATE [SECONDS] [RUNNER]
#   RUNNER = sbt (default) | submit   (submit = spark-submit with the assembly jar, see README)
#   Extra Spark options in the environment variable EXTRA, e.g.  EXTRA="model=off" bash evaluation/bench_batches.sh nomodel 1000 90 submit
# Example:  bash evaluation/bench_batches.sh after 300
# Output:   evaluation/results/batches_LABEL_RATE.log  + one summary line per query (also appended to batches.csv)
set -euo pipefail
LABEL="$1"; RATE="$2"; SECONDS_RUN="${3:-90}"; RUNNER="${4:-sbt}"; EXTRA="${EXTRA:-}"
REPO="$(cd "$(dirname "$0")/.." && pwd)"; cd "$REPO"
mkdir -p evaluation/results
LOG="evaluation/results/batches_${LABEL}_${RATE}.log"

rm -rf checkpoints   # fresh start at the latest offsets
if [ "$RUNNER" = "submit" ]; then
  bash spark/submit.sh rumorradar.RunAll seconds="$SECONDS_RUN" alertAccounts=100000 $EXTRA > "$LOG" 2>&1 &
else
  (cd spark && sbt -batch "runMain rumorradar.RunAll seconds=$SECONDS_RUN alertAccounts=100000 $EXTRA") > "$LOG" 2>&1 &
fi
SPARK_PID=$!

# wait until both streaming queries are running, then send posts for the whole measured period
until [ "$(grep -c 'stream started' "$LOG" || true)" -ge 2 ]; do
  kill -0 $SPARK_PID 2>/dev/null || { echo "Spark exited early, see $LOG"; exit 1; }
  sleep 1
done
.venv/Scripts/python producer/replayer.py --rate "$RATE" --duration "$((SECONDS_RUN - 5))" --seed 42 > "$LOG.replayer" 2>&1
wait $SPARK_PID || true

.venv/Scripts/python evaluation/summarize_batches.py "$LOG" "$LABEL" "$RATE"
