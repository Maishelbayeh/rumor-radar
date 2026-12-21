# Rumor Radar — Big Data Analytics (489124) course project

Student: Mai Shelbayeh (12457383). Instructor: Dr. Hamed Abdelhaq, An-Najah National University.
Individual project, 20% of the final grade. Full brief: `docs/course_project_description.pdf`.
Approved idea + one-page proposal: `docs/proposal.pdf`.

## How to work with Mai
- Explain in Palestinian Arabic, short, with a concrete example for every concept. Code, file names and commands stay in English.
- Her chat UI renders mixed Arabic/English badly (RTL). Prefer short Arabic sentences and put English terms, commands and numbers in code blocks.
- She must be able to explain every line during the demo (the grade drops if she can't). Before writing a component, say in 2–3 lines what it does and why; after writing it, explain how to run it and what output to expect.
- Commit small and often with clear messages. The brief says the commit history must show the work over the semester, not one upload at the end.
- AI assistance is allowed but must be acknowledged in the paper (keep a short log in `docs/ai_usage.md`).

## The idea
During crises, false claims keep circulating on Arabic social media, often reworded, after fact-checkers have already debunked them. The system answers: is a new post repeating a known (debunked) rumor, does it look like a new rumor, and which claims are spreading fastest right now? Users: fact-checkers and newsroom editors.

The doctor asked: "does your system need to detect whether a post is a rumor? how? using only an Arabic fact-checking platform?" Our answer (in the proposal):
1. MinHash LSH matches each post to claims already debunked by Arabic fact-checking platforms. A match = confirmed recycled rumor, linked to its debunk.
2. Unmatched posts get a rumor probability from a logistic regression model trained offline with Spark MLlib on labeled Arabic data (text cues, account features, spread features). High score = candidate rumor for human review.
3. Several fact-checking sources, not one.

## Data
- AraFacts: 6,222 claims from 5 Arabic fact-checking sites (Misbar, Fatabyyano, ...), CSV with veracity labels. https://gitlab.com/bigirqu/AraFacts
- ArCOV19-Rumors: ~9.4K Arabic tweets linked to 138 verified claims, labeled true/false/other. https://gitlab.com/bigirqu/ArCOV-19/-/tree/master/ArCOV19-Rumors (the repo has a commit "Release tweets text" — VERIFY FIRST that tweet text is actually available; if not, we need a fallback text source before building anything else).
- Replayer (Python): publishes JSON `{post_id, author_id, text, event_time}` to Kafka at 50–2,000 posts/s (rate changeable at runtime), adds share events from simulated accounts, and can inject a burst of reworded rumors.

## Pipeline (as written in the proposal — keep it consistent)
- Kafka: topic `posts`, 6 partitions, key = `author_id` (each author's posts stay in order, load spreads over many authors). Topic `matched`, 3 partitions, key = `claim_id` (all posts of one claim in one partition). Topic `alerts`.
- Streaming Q1 (Scala): parse JSON, normalize Arabic text, Bloom filter to skip duplicates, MinHash LSH match to closest known claim, LR model gives rumor probability to unmatched posts. Writes to MongoDB `posts`, and posts that matched a known claim → Kafka `matched` as `{post_id, claim_id, author_id, event_time, similarity, sent_at_ms}`.
- Streaming Q2 (Scala, stateful) reads Kafka `matched` (still a stateful query reading from Kafka; the LSH matching runs only once, in Q1): per claim, window 10 min sliding 1 min, watermark 5 min on event_time (replayed posts can arrive out of order), count posts + distinct accounts (HyperLogLog / approx_count_distinct rsd 0.02), update mode, foreachBatch upsert → MongoDB `claim_windows`; alert when distinct accounts ≥ threshold (read from MongoDB `settings` each batch) → Kafka `alerts` + MongoDB `alerts`. If Q1 retries a batch, `matched` may get duplicates: HLL accounts unaffected, count(*) can be slightly higher.
- Bloom filter design decision (to build later, task 10): key = `post_id` (drop duplicate deliveries) or hash(`author_id` + normalized text) (same account spamming the same text). NEVER drop shares from different accounts — Q2 counts exactly those as spread.
- Run Spark jobs with `spark/submit.sh` (spark-submit), not `sbt runMain`, for the demo.
- MongoDB (via MongoDB Spark Connector): `claims` (label, debunk link), `posts` (match embedded: claim_id, similarity, probability), `claim_windows`; index on (claim_id, window_start).
- Batch Spark SQL: top claims, spread curves, exact-vs-approx evaluation, model precision/recall.
- Offline Spark MLlib: train logistic regression on labeled posts.
- Interface: Streamlit dashboard reading MongoDB. Controls: paste a reworded rumor (suggested: dashboard publishes the text to Kafka and polls MongoDB for the result, so the demo goes through the real pipeline), inject a burst, similarity-threshold slider.

## Probabilistic data structures (parameters already in the proposal)
| Structure | Use | Parameters | Compare with exact |
|---|---|---|---|
| MinHash LSH (Spark ML `MinHashLSH`) | closest known claim without all pairs | b = 20, r = 4 → threshold (1/20)^(1/4) ≈ 0.47 | exact Jaccard on a sample: precision, recall, memory, time |
| HyperLogLog (`approx_count_distinct`) | distinct accounts per claim per window | 2% error: 1.04/√m = 0.02 → m ≈ 2,704 | `countDistinct`: error, memory, time |
| Bloom filter | skip reposts | n = 1M, p = 1% → 9.6 Mbit (1.2 MB), k = 7 | exact set: FPR, memory |

## Mandatory requirements checklist (from the brief — every one is graded)
- [ ] Spark code in Scala. Spark SQL/DataFrames for cleaning, joins, aggregations, analytical queries over stored data.
- [ ] At least one streaming query reads from Kafka and is stateful (windowed aggregation + watermark). Paper must state window, slide, watermark, output mode, sink, and why.
- [ ] Kafka topic with > 1 partition; state the partition key and why.
- [ ] Probabilistic DS: parameters derived from target error (show derivation); compare with exact: error, memory, running time.
- [ ] MongoDB through the MongoDB Spark Connector; justify schema (embedded vs referenced); at least one index the interface relies on; query stored data for final insights.
- [ ] Interface reads from MongoDB with at least one control that changes what the system does.
- [ ] Public Git repo (GitHub/GitLab), real commit history, README with run steps (docker-compose.yml for Kafka + MongoDB, commands for producer, Spark jobs, interface), data sample or download script, scripts that reproduce the performance figures, LaTeX source under `paper/`.
- [ ] Throughput or end-to-end latency at 2–3 input rates.

## Deadlines (all 23:59)
- Proposal feedback from the doctor: by Wed 25 Nov (Approved / Revise on Slack).
- Progress check: Sat 12 Dec — screen recording ≤ 3 min showing records flowing from Kafka into a running Spark streaming query; link on Slack.
- Final: Wed 23 Dec — demo paper PDF (ACM sigconf, ≤ 4 pages + 1 page refs, repo + video links on first page), public repo, demo video ≤ 5 min; links on Slack. Late submissions are not accepted.
- Live demo: Sat 26 Dec — 5 min pitch, 10 min live demo (doctor may change inputs on the spot), 10 min questions.

## Work plan (task split)
Phase 0 — setup (now → 27 Nov)
1. Create public GitHub repo, folder layout (below), first commit.
2. `docker-compose.yml`: Kafka (KRaft, single broker) + MongoDB; create topics `posts` (6 partitions) and `alerts`.
3. sbt project (Scala 2.12, Spark 3.5.x or the installed 3.4.1, Java 17) with spark-sql, spark-sql-kafka-0-10, spark-mllib, mongo-spark-connector.
4. Download AraFacts + ArCOV19-Rumors; check tweet text exists; write `data/README.md` + a small sample.

Phase 1 — data flowing (→ 5 Dec)
5. Python replayer: read posts, publish JSON with event_time, key = author_id, rate control, burst injection, simulated share events.
6. Streaming Q1 skeleton in Scala: read Kafka, parse JSON, normalize Arabic text, write to console, then to MongoDB `posts`.

Phase 2 — progress check (→ 12 Dec)
7. Fit MinHashLSH on AraFacts claims (batch), load it in Q1, write match (claim_id, similarity) into `posts`.
8. Streaming Q2: window 10/1 min, watermark 5 min, approx_count_distinct accounts, foreachBatch → `claim_windows`, alerts.
9. Record the ≤ 3-min progress video and send it on Slack by 12 Dec.

Phase 3 — techniques + evaluation (13 → 18 Dec)
10. Bloom filter for reposts in Q1.
11. Offline MLlib logistic regression (features: text cues, account, spread) + precision/recall on held-out data; load in Q1.
12. Evaluation scripts: LSH vs exact Jaccard, HLL vs countDistinct, Bloom FPR — error, memory, time; throughput/latency at 3 input rates. Save figures.
13. Spark SQL batch queries (top claims, spread curves) and MongoDB index.

Phase 4 — interface (18 → 21 Dec)
14. Streamlit: paste rumor → linked debunk + similarity + probability; inject burst → alert fires; threshold slider. Take the screenshot with numbered callouts.

Phase 5 — paper, video, repo (21 → 23 Dec)
15. Demo paper (ACM sigconf) in `paper/`: abstract, intro, system overview (architecture figure), key techniques, performance highlights, 2–3 demo scenarios, related work (≥ 5 refs, ≥ 2 peer-reviewed), AI acknowledgment.
16. Demo video ≤ 5 min following the paper scenarios. README final pass. Send all links on Slack before 23 Dec 23:59.

## Suggested repo layout
```
rumor-radar/
├── CLAUDE.md
├── README.md
├── docker-compose.yml
├── docs/            # course brief, proposal, ai_usage.md
├── data/            # sample + download script
├── producer/        # Python replayer
├── spark/           # sbt project (Scala): streaming Q1, Q2, batch jobs, model training
├── evaluation/      # exact vs approx, throughput scripts + figures
├── dashboard/       # Streamlit app
└── paper/           # LaTeX (acmart sigconf)
```

## Status log (update as we go)
- 2026-11-17: idea sent on Slack, accepted with the question above.
- 2026-11-23: one-page proposal written (late; due 21 Nov). Waiting for Approved/Revise.
- 2026-11-30: Phase 0 done locally — git repo (3 commits), docker-compose (Kafka KRaft `posts`×6 + `alerts`, MongoDB with indexes) verified running, sbt project (Spark 3.4.1 / Scala 2.12.17) compiles and `DataCheck` reads the sample. Not pushed to GitHub yet (no `gh` CLI; Mai creates the public repo on github.com). Next: Phase 1 — Python replayer (task 5).
- 2026-11-30: Task 5 done — `producer/replayer.py` (confluent-kafka, venv in `.venv/`). Authors are simulated (5,000 accounts, Zipf-like) since ArCOV19 has no author IDs. Each message also carries `type` (post/share/burst), `orig_post_id`, `sent_at_ms` (for latency) and `truth` (evaluation only — the pipeline must not use it). Control commands via stdin or `producer/control.txt`. Tested: 11,808 msgs delivered, 0 lost, each author in exactly one partition, ~5% late. Full ArCOV19 download is slow (GitLab 429), re-run `bash data/download_data.sh` until 138 files. Next: task 6 — Streaming Q1 skeleton in Scala.
- 2026-11-30: Task 6 done — `Q1Ingest.scala` (sink=console|mongo, foreachBatch to Mongo, `_id = post_id`), `ArabicText.normalize` (shared with claims for LSH). IMPORTANT: Mai's PC runs a Windows MongoDB service on 127.0.0.1:27017, so the Docker MongoDB is on host port **27018** — always use `mongodb://localhost:27018`. The Mongo streaming sink (`format("mongodb")` in writeStream) silently wrote to the wrong server; we use foreachBatch. Replayer has `--interval N` (server-like ticks) because Mai wants a clear server→client picture for the demo. Next: task 7 — MinHashLSH on AraFacts claims.
- 2026-12-01: Full ArCOV19-Rumors download finished: 138/138 claim files, 9,414 tweets (matches the paper's ~9.4K). The replayer now uses all of them.
- 2026-12-02: Task 7 done. `BuildClaimIndex` (batch) → `models/` + Mongo `claims`; `ClaimMatcher` does b=20,r=4 banding ourselves because Spark MinHashLSH is OR-only (r=1). First join-based version was slow (~140 rows/s); broadcast-Map version keeps up at 1000/s (~1.1–1.8 s/batch). Tokens = distinct words minus Arabic stop words. Results: self-match 6222/6222; burst 400/400 correct (avg sim 0.80); 187/9589 real ArCOV19 tweets matched genuine AraFacts debunks (checked by eye). Known limit: Jaccard penalizes long posts containing a short claim (claim median 11 words, tweet 29). Next: task 8 — Q2 windows.
- 2026-12-03: Task 8 committed. Q2 slowness fixed in 3 parts (see `evaluation/results/batches.csv`): (1) Q1 → Kafka `matched` → Q2, matching once; (2) `FileSystemBasedCheckpointFileManager` — on Windows the default FileContext checkpoint writes cost ~0.9 s/batch (walCommit+commitOffsets ~430+460 ms → ~20+20 ms); (3) `kafka.fetch.max.wait.ms=10`; plus spark-submit instead of sbt. At 300/s: Q1 median 2.4 → 1.8 s (trigger 2 s), Q2 5.4 → 3.6 s (trigger 5 s). At 1000/s Q1 still falls behind when Q1+Q2 share one JVM. Progress-video script in `docs/progress_video_script.md` (verified run). Repo not yet on GitHub (waiting for Mai to create it). Next: task 11 LR model (step 7 of Mai's plan).
- 2026-12-03: Task 11 v1 done. `TrainRumorModel` (rumor = tweet label False; True/Other = 0; split by claim 100/38, seed 2026; HashingTF 2^16 + IDF + urgency/link/"!" cues; class weight 5.62) → `models/rumor_lr`. Test (38 unseen claims): AUC 0.713; at 0.7 P 0.771 R 0.287; at 0.5 P 0.749 R 0.419. Q1 adds `rumor_prob` (unmatched only) + `status` known_rumor / likely_rumor (≥ 0.7) / unknown; only known_rumor → `matched`. In streaming, `PipelineModel.transform` made Q1 ~7 s/batch (model deserialized per task); `RumorModel.scorer` broadcasts IDF + coefficients and computes the same sigmoid (max diff 0.000000) → Q1 1.9 s at 100/s. In-stream "accuracy" of likely_rumor is inflated (replayed tweets were mostly training data) — report only the held-out numbers. Check: `evaluation/check_status.js`. Next: GitHub push, progress video, task 10 Bloom filter.
- 2026-12-09: Repo pushed to GitHub (public): https://github.com/Maishelbayeh/rumor-radar — remote `origin`, branch `main`, 32 commits. Push after each commit from now on. Next: progress video (due Sat 12 Dec), then task 10 Bloom filter.
- 2026-12-14: All system requirements built. Task 10 Bloom filter (`RepostFilter`, key xxhash64(author_id, text_norm), m 9,585,059 bits, k 7; reposts stored as status `duplicate`, skip LSH/model/Q2). Q1/Q2 read thresholds from MongoDB `settings` every batch; `q1_batches`/`q2_batches` metrics. Task 12 `EvaluateSketches`: LSH recall 0.975 with 2,139 vs 63.1M pairs; HLL rsd 0.02 +1.19% at 1M, 3.3 KB vs 97.5 MB; Bloom FPR 1.004%, 1.2 vs 60.1 MB. Task 13 `BatchAnalytics` (Spark SQL over MongoDB → `insights`; stream HLL vs exact: mean |err| 0.93%). Task 14 dashboard `dashboard/app.py` (check a post through Kafka, sliders, burst, live spread). Benchmarks (label `final`): Q1 median 602/693/923 ms at 100/300/1000 posts/s, latency ~1.3 s — Q1 now keeps up at 1000/s. Old READMEs/docs removed; one README explains the whole system. Spark driver bound to 127.0.0.1 (startup failed after a network change). Slow runs on Mai's PC came from low free RAM (Chrome/Teams/other Docker project): close them before measuring or demoing. Next: paper (task 15), demo video (task 16).
- 2026-12-20: New dashboard (6 pages, `dashboard/app_pages`) and RUNS: every `RunAll` start or dashboard "New run" writes to `posts_rN`, `alerts_rN`, ... with its own `checkpoints/rN` (`Runs.scala`; `resume=true` continues). Start all with `bash start.sh`. Bug fixed: posts matching a claim labelled True were called known_rumor (42 of 1,103) -> new status `verified_true`. `EvaluateModel`: on 506 unseen rumor tweets LSH finds 18, LSH + model 162; model adds 40 ms per 2,000 posts (2% of the trigger). On battery everything is 10-20x slower: plug in. Next: paper (task 15), demo video (task 16).
- 2026-12-20: "Is the model worth it?" (README section 6): 1,614 of 1,753 False tweets (92%) have no LSH match; on the 488 of them in test claims the model flags 144 (p>=0.7) / 197 (p>=0.5), the keyword rule 102. Test AUC: random 0.487, keyword 0.577, LR 0.713; bootstrap over claims 95% CI of the difference 0.005..0.280 (model better in 98%). Same number flagged: precision 0.82 vs 0.76; the gain is mostly recall. Stream cost at 1,000/s (`model=off`): +28 / +30 ms Q1 median (`latency_ms` is stamped BEFORE LSH + model + write, so it misses ~0.4 s at 1,000/s and cannot show the model's cost). Note: `bench_batches.sh` deletes `checkpoints/` (all runs; a later `resume=true` starts a new run).
