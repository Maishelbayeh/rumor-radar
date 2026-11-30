# Data — Rumor Radar

Two public Arabic datasets. **The full data is not committed** (too large); a small sample lives in
`data/samples/`, and `data/download_data.sh` fetches the full data into `data/raw/` (git-ignored).

```bash
bash data/download_data.sh
```

---

## 1. AraFacts — known (debunked) claims for LSH matching
Source: <https://gitlab.com/bigirqu/AraFacts> · Paper: AraFacts (WANLP 2021)

- **`AraFacts.csv` — 6,222 claims** (the version this project uses; matches the proposal).
  There is also a larger `AraFacts 2.csv` (18,598 claims, 2024 update) in the repo — not used for now.
- Claim **text is included directly** (column `claim`) — no crawling/hydration needed.
- 13 columns: `ClaimID, claim, description, source, date, source_label, normalized_label,
  source_category, normalized_category, source_url, claim_urls, evidence_urls, claim_type`.
- Sources (5): Misbar 2952, Fatabyyano 1503, FactuelAFP 973, Verify-sy 707, Maharat-news 87.
- `normalized_label`: False 4037, Partly-false 1891, True 198, Sarcasm 90, Unverifiable 6.
- `AraFacts_content.csv`: full fact-checking article text per `ClaimID` (for the debunk link).

Sample: [`samples/arafacts/AraFacts_sample.csv`](samples/arafacts/AraFacts_sample.csv) — header + 50 rows.

## 2. ArCOV19-Rumors — labeled Arabic tweets for the LR model + replayer
Source: <https://gitlab.com/bigirqu/ArCOV-19/-/tree/master/ArCOV19-Rumors> · Paper: ArCOV19-Rumors (WANLP 2021)

- 138 verified claims, ~9.4K relevant tweets (claim-verification subset).
- ✅ **Tweet text IS available** (confirmed 2026-11-24). The commit
  `Release tweets text for ArCOV19-Rumors dataset` (2021-03-29) added it — **no Twitter/X API hydration needed.**
- `claim_verification/claims` — TSV: `ClaimID, Claim, ClaimLabel, Category, ClaimSource`.
  138 claims: 95 FALSE, 43 TRUE.
- `claim_verification/relevant_tweets/claim001.txt … claim138.txt` — TSV per claim:
  `tweetID <tab> label <tab> tweetText`. Per-tweet `label` ∈ {True, False, Other}.
  (Note: some tweets contain newlines, so parse as proper TSV, not line-by-line.)
- `tweet_verification/Tweets.txt` — TSV (`tweetID, label, tweetText`), 3,584 tweets, True/False only.

Sample: [`samples/arcov19_rumors/`](samples/arcov19_rumors/) — full `claims.tsv` + 5 `relevant_tweets` files
(`claim001` trimmed to ~40 tweets to keep the repo light).

---

### How each dataset is used in the pipeline
- **AraFacts `claim` column** → the known-rumor set that **MinHash LSH** matches new posts against;
  `AraFacts_content.csv` / `source_url` → the debunk link shown in the dashboard.
- **ArCOV19-Rumors tweets** → (a) replayed to Kafka by the Python producer, (b) labeled training data
  (True/False) for the offline **logistic-regression** rumor model.
