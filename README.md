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

## Run steps
_Work in progress — filled in as each component is added._
