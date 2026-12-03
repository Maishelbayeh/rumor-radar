# Rumor Radar

Real-time detection of recycled and new rumors on Arabic social media during crises.
Big Data Analytics (489124) course project — An-Najah National University.

**Question the system answers:** is a new post repeating a claim that Arabic fact-checkers already
debunked (even if reworded)? Does it look like a new rumor? Which claims are spreading fastest right now?

## Architecture (short)
```
Python replayer ──► Kafka `posts` (6 partitions, key = author_id)
                        │
                        ▼
  Q1 (Spark Structured Streaming, Scala): normalize Arabic → [Bloom filter] → MinHash LSH match → LR rumor probability
        │                                   │
        ▼                                   ▼
  MongoDB `posts`              Kafka `matched` (3 partitions, key = claim_id; only matched posts)
                                            │
                                            ▼
  Q2 (stateful): per claim, window 10 min / slide 1 min / watermark 5 min, count + approx distinct accounts (HLL)
        │                                   │
        ▼                                   ▼
  MongoDB `claim_windows`          Kafka `alerts` + MongoDB `alerts`  ──► Streamlit dashboard
```
`[...]` = planned, not built yet.

## Repo layout
| Folder | Content |
|---|---|
| `data/` | dataset sample + `download_data.sh` (see `data/README.md`) |
| `producer/` | Python replayer → Kafka |
| `spark/` | sbt project (Scala): streaming Q1, Q2, batch jobs, model training |
| `evaluation/` | exact vs approximate comparisons, throughput scripts, figures |
| `dashboard/` | Streamlit app |
| `paper/` | LaTeX demo paper (ACM sigconf) |
| `docs/` | course brief, proposal, AI-usage log |

## Requirements
Docker, Java 17, sbt 1.9, Spark 3.4.1 (Scala 2.12), Python 3.10+.
On Windows, `HADOOP_HOME` must point to a folder with `bin/winutils.exe` and `bin/hadoop.dll`.

## Run steps
All commands run from the repo root (Git Bash on Windows). Spark jobs run with **spark-submit**
through `spark/submit.sh` (measured faster than `sbt runMain`, see `evaluation/results/batches.csv`).
```bash
# 0. Spark location (Spark 3.4.1)
export SPARK_HOME=/path/to/spark-3.4.1-bin-hadoop3

# 1. Data (full datasets -> data/raw/, a sample is already in data/samples/)
bash data/download_data.sh

# 2. Kafka + MongoDB (creates topics `posts` (6 partitions), `matched` (3), `alerts`, and the MongoDB indexes)
docker compose up -d
docker logs rr-kafka-init          # shows: posts PartitionCount: 6, matched PartitionCount: 3

# 3. Build the jar (once, and after every code change)
bash spark/submit.sh build

# 4. Spark smoke test (reads the AraFacts sample with Spark SQL)
bash spark/submit.sh rumorradar.DataCheck

# 5. Build the MinHash LSH index of known claims (once; also fills MongoDB `claims`)
bash spark/submit.sh rumorradar.BuildClaimIndex                  # expect: self-match: 6222 / 6222

# 5b. Train the rumor-probability model (once, ~3 min; LR on ArCOV19, split by claim -> models/rumor_lr)
bash spark/submit.sh rumorradar.TrainRumorModel                  # prints AUC, precision/recall/F1 on 38 unseen claims

# 6. Streaming: Q1 + Q2 together (terminal 1)
bash spark/submit.sh rumorradar.RunAll alertAccounts=50
#    Q1: Kafka posts -> normalize -> LSH match -> rumor_prob for unmatched posts -> status
#        (known_rumor | likely_rumor | unknown) -> MongoDB `posts`; known_rumor posts -> Kafka `matched`
#    Q2: Kafka matched -> windows + HLL -> MongoDB `claim_windows`, alerts -> Kafka/MongoDB `alerts`
#    or Q1 alone with console output:  bash spark/submit.sh rumorradar.Q1Ingest sink=console

# 7. Replayer: ArCOV19 tweets -> Kafka `posts` (terminal 2)
python -m venv .venv
.venv/Scripts/pip install -r producer/requirements.txt      # Linux/macOS: .venv/bin/pip
.venv/Scripts/python producer/replayer.py --rate 100 --interval 2
#    while it runs, type:  rate 1000  |  burst 300  |  stats  |  quit
#    (or append the same commands to producer/control.txt — this is what the dashboard does)

# change the alert threshold while Q2 runs (the dashboard slider will do this):
docker exec -i rr-mongodb mongosh rumor_radar --eval 'db.settings.updateOne({_id:"alerts"},{$set:{alert_accounts:150}},{upsert:true})'
```
For development, `sbt "runMain rumorradar.<Class> key=value ..."` (from `spark/`) runs the same jobs.

### Performance figures
```bash
bash evaluation/bench_batches.sh LABEL RATE 90 submit     # Q1 + Q2 batch durations; appends to evaluation/results/batches.csv
bash evaluation/bench_read.sh LABEL RATE 60               # Kafka read-only diagnostic
```
Check the stored matches (burst accuracy, examples of real tweets matched to debunked claims):
`docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_matches.js`

Check the post status (counts per status, rule checks, likely_rumor examples):
`docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_status.js`

MongoDB is exposed on host port **27018** (`mongodb://localhost:27018`), because 27017 is often
taken by a locally installed MongoDB service.

_More steps (Bloom filter, dashboard) are added as each component is built._
