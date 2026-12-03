"""Summarize micro-batch durations printed by the ProgressPrinter listener (Common.scala).

Reads lines like  ">>> [q2] batch   12 | rows    900 | ... | took  1234 ms | ..."
skips the first 3 non-empty batches of each query (JVM warm-up), and prints per query:
batches, median / p90 / max duration, mean rows per batch, and the trigger it must keep up with.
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


def main(log, label, rate):
    batches = {}
    with open(log, encoding="utf-8", errors="replace") as f:
        for line in f:
            m = LINE.search(line)
            if m:
                q, _bid, rows, took = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
                batches.setdefault(q, []).append((rows, took))

    out = os.path.join(os.path.dirname(log), "batches.csv")
    new = not os.path.exists(out)
    with open(out, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["label", "rate", "query", "batches", "median_ms", "p90_ms", "max_ms", "mean_rows", "trigger_ms"])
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
            print(f"{label:8s} rate={rate:>5} {q}: {len(took):3d} batches | median {med:6.0f} ms | p90 {p90:6d} ms | "
                  f"max {took[-1]:6d} ms | {mean_rows:7.0f} rows/batch | trigger {trig} ms")
            w.writerow([label, rate, q, len(took), med, p90, took[-1], round(mean_rows), trig])


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
