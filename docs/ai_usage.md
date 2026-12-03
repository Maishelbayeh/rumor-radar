# AI usage log

AI assistance (Claude, via Claude Code) is used in this project and is acknowledged in the paper.
Every generated piece was read, run and explained by me before committing.

| Date | What the AI helped with | What I did / checked |
|---|---|---|
| 2026-11-24 | Checking that ArCOV19-Rumors tweet text is available; data README, download script, sample | Ran the script, opened the files, confirmed the columns |
| 2026-11-30 | Repo skeleton (.gitignore, README), docker-compose for Kafka + MongoDB, sbt project setup | Started the containers, listed topics, compiled the sbt project |
| 2026-11-30 | Python replayer (rate control, shares, late events, reworded bursts); fixing the download script on Windows | Ran it at 200 → 1000 posts/s, checked partitions and that each author stays in one partition |
| 2026-11-30 | Streaming Q1 skeleton (Kafka → JSON → Arabic normalization → console/MongoDB), per-batch progress listener, replayer `--interval` mode; found that a local Windows MongoDB was taking port 27017 | Ran server+client together: each 200-post tick = one 200-row micro-batch; counted documents in MongoDB = rows read |
| 2026-12-02 | MinHash LSH index + matcher (manual b=20/r=4 banding on Spark MinHashLSH hashes, broadcast lookup), NFKC + Arabic-Indic digit normalization | Checked self-match 6222/6222, burst accuracy 400/400, read real matched tweets vs claims by eye; compared speed of join vs broadcast versions |
| 2026-12-03 | Progress report (`docs/progress_report.md`): pipeline, what was built, what was verified and with which numbers, open problems | Read it to prepare for the progress video and the demo questions |
