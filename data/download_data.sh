#!/usr/bin/env bash
# Download the full datasets for Rumor Radar (not committed to the repo).
# Usage:  bash data/download_data.sh        (safe to re-run: skips files already downloaded)
# Output: data/raw/arafacts/  and  data/raw/arcov19_rumors/
set -euo pipefail

RAW_DIR="$(dirname "$0")/raw"
AF_RAW="https://gitlab.com/bigirqu/AraFacts/-/raw/master"
AC_RAW="https://gitlab.com/bigirqu/ArCOV-19/-/raw/master"

# GitLab rate-limits many quick requests (HTTP 429) -> retry with a pause.
fetch() {  # fetch URL OUTFILE
  [ -s "$2" ] && return 0
  curl -fsSL --retry 6 --retry-delay 10 "$1" -o "$2"
}

mkdir -p "$RAW_DIR/arafacts" "$RAW_DIR/arcov19_rumors/relevant_tweets"

echo "==> AraFacts (6,222 claims)"
fetch "$AF_RAW/Dataset/AraFacts/AraFacts.csv"          "$RAW_DIR/arafacts/AraFacts.csv"
fetch "$AF_RAW/Dataset/AraFacts/AraFacts_content.csv"  "$RAW_DIR/arafacts/AraFacts_content.csv"
# Newer extended version (18,598 claims) — optional, uncomment if needed:
# fetch "$AF_RAW/Dataset/AraFacts%202/AraFacts%202.csv" "$RAW_DIR/arafacts/AraFacts_v2.csv"

echo "==> ArCOV19-Rumors: claims file + one relevant_tweets file per claim"
fetch "$AC_RAW/ArCOV19-Rumors/claim_verification/claims" "$RAW_DIR/arcov19_rumors/claims.tsv"

# Claim IDs are the first column of claims.tsv (001 ... 138); tweets are in claimNNN.txt
for id in $(tail -n +2 "$RAW_DIR/arcov19_rumors/claims.tsv" | cut -f1 | tr -d '\r'); do
  fetch "$AC_RAW/ArCOV19-Rumors/claim_verification/relevant_tweets/claim$id.txt" \
        "$RAW_DIR/arcov19_rumors/relevant_tweets/claim$id.txt"
  sleep 0.3
done

# Propagation networks (spread features for the rumor model): per claim, blocks of
#   ##<source tweet id>##  then one retweet id (or reply-thread tweet id) per line.
# Note: the folder name is spelled "propogation" in the dataset repo.
# ~270 small files: one sparse git clone of only this folder (per-file downloads hit GitLab's HTTP 429 limit).
# Some claims have no retweets / replies, so expect ~134 and ~132 files, not 138.
PN="ArCOV19-Rumors/claim_verification/propogation_networks"
echo "==> ArCOV19-Rumors: propagation networks (retweets + replies)"
if [ ! -s "$RAW_DIR/arcov19_rumors/retweets/claim001.txt" ]; then
  TMP="$(mktemp -d)"
  git clone -q --depth 1 --filter=blob:none --sparse https://gitlab.com/bigirqu/ArCOV-19.git "$TMP/repo"
  git -C "$TMP/repo" sparse-checkout set "$PN"
  for kind in retweets replies; do
    mkdir -p "$RAW_DIR/arcov19_rumors/$kind"
    for f in "$TMP/repo/$PN/$kind"/claim*; do cp "$f" "$RAW_DIR/arcov19_rumors/$kind/$(basename "$f").txt"; done
  done
  rm -rf "$TMP"
fi

echo "==> Done. Files in: $RAW_DIR"
find "$RAW_DIR" -type f | wc -l | xargs echo "files downloaded:"
