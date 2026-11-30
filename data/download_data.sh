#!/usr/bin/env bash
# Download the full datasets for Rumor Radar (not committed to the repo).
# Usage:  bash data/download_data.sh
# Output: data/raw/arafacts/  and  data/raw/arcov19_rumors/
set -euo pipefail

RAW_DIR="$(dirname "$0")/raw"
AF_API="https://gitlab.com/api/v4/projects/bigirqu%2FAraFacts/repository"
AC_API="https://gitlab.com/api/v4/projects/bigirqu%2FArCOV-19/repository"
AF_RAW="https://gitlab.com/bigirqu/AraFacts/-/raw/master"
AC_RAW="https://gitlab.com/bigirqu/ArCOV-19/-/raw/master"

mkdir -p "$RAW_DIR/arafacts" "$RAW_DIR/arcov19_rumors/relevant_tweets"

echo "==> AraFacts (6,222 claims)"
curl -fsSL "$AF_RAW/Dataset/AraFacts/AraFacts.csv"          -o "$RAW_DIR/arafacts/AraFacts.csv"
curl -fsSL "$AF_RAW/Dataset/AraFacts/AraFacts_content.csv"  -o "$RAW_DIR/arafacts/AraFacts_content.csv"
# Newer extended version (18,598 claims) — optional, uncomment if needed:
# curl -fsSL "$AF_RAW/Dataset/AraFacts%202/AraFacts%202.csv" -o "$RAW_DIR/arafacts/AraFacts_v2.csv"

echo "==> ArCOV19-Rumors: claims file + 138 relevant_tweets files"
curl -fsSL "$AC_RAW/ArCOV19-Rumors/claim_verification/claims" \
     -o "$RAW_DIR/arcov19_rumors/claims.tsv"

# List all relevant_tweets files via the API (handles pagination), then download each.
page=1
while :; do
  names=$(curl -fsSL "$AC_API/tree?path=ArCOV19-Rumors/claim_verification/relevant_tweets&ref=master&per_page=100&page=$page" \
          | python -c "import sys,json;[print(x['name']) for x in json.load(sys.stdin) if x['name'].endswith('.txt')]")
  [ -z "$names" ] && break
  for n in $names; do
    curl -fsSL "$AC_RAW/ArCOV19-Rumors/claim_verification/relevant_tweets/$n" \
         -o "$RAW_DIR/arcov19_rumors/relevant_tweets/$n"
  done
  page=$((page+1))
done

echo "==> Done. Files in: $RAW_DIR"
find "$RAW_DIR" -type f | wc -l | xargs echo "files downloaded:"
