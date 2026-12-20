#!/usr/bin/env bash
# Start the whole system with one command (repo root):   bash start.sh
#   1. Kafka + MongoDB (Docker)    2. dashboard -> http://localhost:8501    3. Spark Q1 + Q2 in this terminal
# Every start opens a NEW RUN: new MongoDB collections (posts_r8, alerts_r8, ...), new windows, empty Bloom filter.
# Then press "Start the stream" in the dashboard. Ctrl+C here stops Spark and the dashboard (Docker keeps running).
# Options go to RunAll:  bash start.sh resume=true     continues the last run instead of opening a new one
set -euo pipefail
cd "$(dirname "$0")"
PY=.venv/Scripts/python; [ -f "$PY.exe" ] || PY=.venv/bin/python

[ -d models/rumor_lr ] && [ -d models/claim_index ] || {
  echo "Build the index and the model first: see 'How to run' in README.md"; exit 1; }

docker compose up -d
echo "waiting for Kafka and MongoDB..."
until docker exec rr-mongodb mongosh --quiet --eval 'db.runCommand({ping: 1}).ok' 2>/dev/null | grep -q 1; do sleep 1; done
until [ "$(docker inspect -f '{{.State.Health.Status}}' rr-kafka)" = healthy ]; do sleep 1; done

"$PY" -m streamlit run dashboard/app.py --server.port 8501 --browser.gatherUsageStats false &
DASHBOARD=$!
trap 'kill $DASHBOARD 2>/dev/null || true' EXIT

bash spark/submit.sh rumorradar.RunAll "$@"
