"""Summarize micro-batch durations printed by the ProgressPrinter listener (Common.scala).

Reads lines like  ">>> [q2] batch   12 | rows    900 | ... | took  1234 ms | ..."
skips the first 3 non-empty batches of each query (JVM warm-up), and prints per query:
batches, median / p90 / max duration, mean rows per batch, the trigger it must keep up with, and for Q1 the
median end-to-end latency (replayer sent -> Q1 decided, from Q1's own ">>> [q1] batch ... latency p50 N ms" lines).
Appends the same numbers to evaluation/results/batches.csv.

Usage: python evaluation/summarize_batches.py LOG LABEL RATE
"""
import csv
import os
import re
import statistics
import sys

WARMUP = 3
TRIGGER_MS = {"q1": 2000, "q2": 5000, "read": 2000}
LINE = re.compile(r">>> \[(\w+)\] batch\s+(\d+) \| rows\s+(\d+) .*?\| took\s+(\d+) ms")
LATENCY = re.compile(r">>> \[q1\] batch\s+\d+ \|\s+(\d+) posts .*?latency p50\s+(\d+) ms")


def main(log, label, rate):
    batches = {}
    latencies = []
    with open(log, encoding="utf-8", errors="replace") as f:
        for line in f:
            lat = LATENCY.search(line)
            if lat and int(lat.group(1)) > 0:
                latencies.append(int(lat.group(2)))
            m = LINE.search(line)
            if m:
                q, _bid, rows, took = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
                batches.setdefault(q, []).append((rows, took))

    out = os.path.join(os.path.dirname(log), "batches.csv")
    new = not os.path.exists(out)
    with open(out, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["label", "rate", "query", "batches", "median_ms", "p90_ms", "max_ms", "mean_rows", "trigger_ms",
                        "median_latency_ms"])
        for q in sorted(batches):
            rows = batches[q][WARMUP:]
            if not rows:
                print(f"{label} rate={rate} {q}: no batches after warm-up")
                continue
            took = sorted(t for _, t in rows)
            p90 = took[min(len(took) - 1, int(0.9 * len(took)))]
            med = statistics.median(took)
            mean_rows = statistics.mean(r for r, _ in rows)
            trig = TRIGGER_MS.get(q, 0)
            lat = statistics.median(latencies[WARMUP:]) if q == "q1" and len(latencies) > WARMUP else ""
            print(f"{label:8s} rate={rate:>5} {q}: {len(took):3d} batches | median {med:6.0f} ms | p90 {p90:6d} ms | "
                  f"max {took[-1]:6d} ms | {mean_rows:7.0f} rows/batch | trigger {trig} ms | latency p50 {lat} ms")
            w.writerow([label, rate, q, len(took), med, p90, took[-1], round(mean_rows), trig, lat])


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
