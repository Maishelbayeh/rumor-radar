"""Figures for the paper's Performance section, from the CSV files in evaluation/results.

  fig_lsh_scurve.png     P(LSH candidate) per exact-Jaccard bin: measured vs theory 1 - (1 - J^4)^20
  fig_hll.png            HyperLogLog: relative error and memory vs number of distinct accounts (rsd 0.01 / 0.02 / 0.05)
  fig_bloom.png          Bloom filter: measured vs target false-positive rate, memory vs an exact set
  fig_throughput.png     Q1 / Q2 median micro-batch time at 3 input rates vs their trigger (needs batches.csv rows "final")

Inputs come from:  bash spark/submit.sh rumorradar.EvaluateSketches   and   bash evaluation/bench_batches.sh final RATE 90 submit
Run (repo root):   .venv/Scripts/python evaluation/plot_figures.py
"""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

RESULTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")


def read(name):
    path = os.path.join(RESULTS, name)
    return pd.read_csv(path, comment="#") if os.path.exists(path) else None


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(RESULTS, name), dpi=200)
    plt.close(fig)
    print("wrote", os.path.join(RESULTS, name))


def lsh_scurve():
    c = read("lsh_scurve.csv")
    if c is None:
        return
    c["j"] = (c.j_from + c.j_to) / 2
    fig, ax = plt.subplots(figsize=(4.2, 3))
    ax.plot(c.j, c.theory_p_candidate, "-", label="theory $1-(1-J^4)^{20}$")
    ax.plot(c.j, c.measured_p_candidate, "o", label="measured (post, claim) pairs")
    ax.axvline((1 / 20) ** (1 / 4), ls="--", c="gray", lw=1)
    ax.text((1 / 20) ** (1 / 4) + 0.01, 0.05, "threshold 0.47", color="gray", fontsize=8)
    ax.set_xlabel("exact Jaccard similarity of the pair")
    ax.set_ylabel("P(pair is an LSH candidate)")
    ax.legend(fontsize=8, loc="upper left")
    save(fig, "fig_lsh_scurve.png")


def hll():
    h = read("hll_vs_exact.csv")
    if h is None:
        return
    fig, (a, b) = plt.subplots(1, 2, figsize=(7, 2.8))
    for rsd, g in h.groupby("rsd"):
        a.plot(g.distinct, g.rel_error.abs() * 100, "o-", label=f"rsd {rsd} (m={int(g.registers.iloc[0])})")
        a.axhline(g.expected_std_error.iloc[0] * 100, ls=":", lw=1, c=a.lines[-1].get_color())
    a.set_xscale("log"); a.set_xlabel("distinct accounts"); a.set_ylabel("|relative error| %")
    a.legend(fontsize=7)
    g = h[h.rsd == 0.02]
    b.plot(g.distinct, g.exact_bytes / 1e6, "o-", label="exact set (countDistinct)")
    b.plot(g.distinct, g.hll_bytes / 1e6, "s-", label="HLL registers, rsd 0.02")
    b.set_xscale("log"); b.set_yscale("log"); b.set_xlabel("distinct accounts"); b.set_ylabel("memory (MB)")
    b.legend(fontsize=7)
    save(fig, "fig_hll.png")


def bloom():
    f = read("bloom_vs_exact.csv")
    if f is None:
        return
    fig, (a, b) = plt.subplots(1, 2, figsize=(7, 2.6))
    x = range(len(f))
    labels = [f"p={p:g}" for p in f.target_fpr]
    a.bar([i - 0.2 for i in x], f.target_fpr * 100, 0.4, label="target")
    a.bar([i + 0.2 for i in x], f.measured_fpr * 100, 0.4, label="measured")
    a.set_xticks(list(x)); a.set_xticklabels(labels); a.set_ylabel("false-positive rate %"); a.legend(fontsize=8)
    b.bar([i - 0.2 for i in x], f.bloom_bytes / 1e6, 0.4, label="Bloom filter")
    b.bar([i + 0.2 for i in x], f.exact_bytes / 1e6, 0.4, label="exact HashSet")
    b.set_xticks(list(x)); b.set_xticklabels(labels); b.set_ylabel("memory (MB), n = 1,000,000"); b.legend(fontsize=8)
    save(fig, "fig_bloom.png")


def throughput():
    t = read("batches.csv")
    if t is None or "final" not in set(t.label):
        print("skip fig_throughput.png: run  bash evaluation/bench_batches.sh final RATE 90 submit  for 3 rates first")
        return
    t = t[t.label == "final"]
    fig, ax = plt.subplots(figsize=(4.2, 3))
    for q, g in t.groupby("query"):
        g = g.sort_values("rate")
        ax.plot(g.rate, g.median_ms / 1000, "o-", label=f"{q.upper()} median batch time")
        ax.axhline(g.trigger_ms.iloc[0] / 1000, ls="--", lw=1, c=ax.lines[-1].get_color())
    ax.set_xlabel("input rate (posts/s)"); ax.set_ylabel("seconds"); ax.legend(fontsize=8)
    ax.set_title("dashed = trigger (keeps up while below)", fontsize=8)
    save(fig, "fig_throughput.png")


if __name__ == "__main__":
    lsh_scurve()
    hll()
    bloom()
    throughput()
