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
      Spark Structured Streaming (Scala)
        Q1: normalize Arabic → Bloom filter (reposts) → MinHash LSH match → LR rumor probability
        Q2: per-claim window 10 min / slide 1 min / watermark 5 min, approx distinct accounts (HLL)
                        │
                        ▼
              MongoDB (claims, posts, claim_windows) ──► Streamlit dashboard
```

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
All commands run from the repo root.
```bash
# 1. Data (full datasets -> data/raw/, a sample is already in data/samples/)
bash data/download_data.sh

# 2. Kafka + MongoDB (creates topics `posts` (6 partitions) and `alerts`, and the MongoDB indexes)
docker compose up -d
docker logs rr-kafka-init          # shows: posts PartitionCount: 6

# 3. Spark smoke test (reads the AraFacts sample with Spark SQL)
(cd spark && sbt "runMain rumorradar.DataCheck")

# 4. Replayer: ArCOV19 tweets -> Kafka `posts` (key = author_id)
python -m venv .venv
.venv/Scripts/pip install -r producer/requirements.txt      # Linux/macOS: .venv/bin/pip
.venv/Scripts/python producer/replayer.py --rate 100
#    while it runs, type:  rate 1000  |  burst 300  |  stats  |  quit
#    (or append the same commands to producer/control.txt — this is what the dashboard does)

# 5. Build the MinHash LSH index of known claims (once; also fills MongoDB `claims`)
(cd spark && sbt "runMain rumorradar.BuildClaimIndex")

# 6. Streaming Q1 (Kafka -> parse JSON -> normalize Arabic -> LSH match -> console or MongoDB `posts`)
(cd spark && sbt "runMain rumorradar.Q1Ingest sink=console")     # prints rows + per-batch progress
(cd spark && sbt "runMain rumorradar.Q1Ingest sink=mongo")       # writes to MongoDB rumor_radar.posts
#    in another terminal, a "server" that sends one batch every 2 s:
.venv/Scripts/python producer/replayer.py --rate 100 --interval 2
```
Check the stored matches (burst accuracy, examples of real tweets matched to debunked claims):
`docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_matches.js`

MongoDB is exposed on host port **27018** (`mongodb://localhost:27018`), because 27017 is often
taken by a locally installed MongoDB service.

_More steps (Q2, dashboard) are added as each component is built._
