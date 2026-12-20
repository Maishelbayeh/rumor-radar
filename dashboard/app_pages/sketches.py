"""Approx vs exact: the three probabilistic structures against the exact methods. Numbers: EvaluateSketches (CSV files)."""
import pandas as pd
import streamlit as st

import rr

INK, RED, GRAY = "#3c5a78", "#c5281c", "#b4bec7"
lsh, cost, curve, hll, bloom = (rr.csv(n) for n in ["lsh_vs_exact.csv", "lsh_cost.csv", "lsh_scurve.csv", "hll_vs_exact.csv", "bloom_vs_exact.csv"])
if any(x is None for x in (lsh, cost, curve, hll, bloom)):
    st.info("Run `bash spark/submit.sh rumorradar.EvaluateSketches` first.")
    st.stop()

exact, approx = cost.set_index("method").loc["exact"], cost.set_index("method").loc["lsh"]
recall = lsh.set_index("subset").loc["all", "recall"]
st.header("Three small errors buy a system that keeps up", anchor=False)
a, b, c = st.columns(3, gap="medium")
million = hll[(hll.rsd == 0.02) & (hll.distinct == 1_000_000)].iloc[0]
one = bloom[bloom.target_fpr == 0.01].iloc[0]
with a.container(border=True, height="stretch"):
    st.markdown("**MinHash LSH** finds the known claim")
    st.metric("Comparisons", f"{int(approx.pairs_compared):,}", f"instead of {int(exact.pairs_compared):,}", delta_color="off", delta_arrow="off")
    st.markdown(f"Price: it misses {1 - recall:.1%} of the matches.")
with b.container(border=True, height="stretch"):
    st.markdown("**HyperLogLog** counts distinct accounts")
    st.metric("Memory for 1 million accounts", f"{million.hll_bytes / 1e3:.1f} KB", f"instead of {million.exact_bytes / 1e6:.1f} MB", delta_color="off", delta_arrow="off")
    st.markdown(f"Price: the count was {abs(million.rel_error):.1%} off.")
with c.container(border=True, height="stretch"):
    st.markdown("**Bloom filter** remembers reposts")
    st.metric("Memory for 1 million posts", f"{one.bloom_bytes / 1e6:.1f} MB", f"instead of {one.exact_bytes / 1e6:.0f} MB", delta_color="off", delta_arrow="off")
    st.markdown(f"Price: {one.measured_fpr:.1%} of new posts are called reposts. It never misses a real one.")

# ------------------------------------------------------------------------------------------------- LSH
st.subheader("LSH: our 20 bands of 4 hashes behave as the formula predicts", anchor=False)
left, right = st.columns([3, 2], gap="large")
with left:
    df = pd.DataFrame({"j": ((curve.j_from + curve.j_to) / 2).round(3), "Measured": curve.measured_p_candidate, "Formula": curve.theory_p_candidate})
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "percent"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 24, "bottom": 28, "containLabel": True},
        "xAxis": {"type": "value", "min": 0, "max": 1, "name": "Jaccard similarity", "nameLocation": "middle", "nameGap": 28},
        "yAxis": {"type": "value", "min": 0, "max": 1, "axisLabel": {"formatter": "percent"}},
        "series": [{"type": "line", "name": "Formula", "encode": {"x": "j", "y": "Formula"}, "showSymbol": False,
                    "itemStyle": {"color": GRAY}, "lineStyle": {"width": 6}},
                   {"type": "line", "name": "Measured", "encode": {"x": "j", "y": "Measured"}, "symbolSize": 8, "itemStyle": {"color": RED},
                    "markLine": {"symbol": "none", "data": [{"xAxis": 0.47, "name": "0.47"}], "label": {"formatter": "{b}"}}}]},
        height=330, alt="Probability that a claim becomes a candidate, by similarity: measured follows the formula")
with right:
    st.latex(r"P(\text{candidate}) = 1-(1-J^{4})^{20}")
    st.latex(r"\text{threshold} \approx (1/20)^{1/4} = 0.47")
    st.markdown("Similar pairs almost always meet in a band. Different pairs almost never do, so they are never compared.")
    st.dataframe(lsh[["subset", "posts", "exact_matches", "lsh_found", "recall"]], hide_index=True, alt="LSH recall per group of posts")

# ------------------------------------------------------------------------------------------------- HLL
st.subheader("HyperLogLog: the memory stays flat while the exact set grows", anchor=False)
left, right = st.columns([3, 2], gap="large")
with right:
    rsd = st.segmented_control("Accepted error (rsd)", sorted(hll.rsd.unique()), default=0.02, required=True, format_func=lambda v: f"{v:.0%}")
    h = hll[hll.rsd == rsd]
    st.latex(r"\frac{1.04}{\sqrt{m}} = 0.02 \;\Rightarrow\; m = 2704 \;\rightarrow\; 2^{12} = 4096")
    st.dataframe(pd.DataFrame({"Accounts": h.distinct, "Counted": h.approx, "Error": h.rel_error * 100, "Exact (ms)": h.exact_ms, "HLL (ms)": h.approx_ms}),
                 hide_index=True, alt="HyperLogLog count and error per number of accounts",
                 column_config={"Error": st.column_config.NumberColumn(format="%.2f%%"), "Exact (ms)": st.column_config.NumberColumn(format="%.0f"),
                                "HLL (ms)": st.column_config.NumberColumn(format="%.0f")})
with left:
    df = pd.DataFrame({"accounts": h.distinct.map("{:,}".format), "Exact set": h.exact_bytes / 1e3, "HyperLogLog": h.hll_bytes / 1e3})
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "%,.1f KB"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 24, "bottom": 28, "containLabel": True},
        "xAxis": {"type": "category", "name": "distinct accounts", "nameLocation": "middle", "nameGap": 28},
        "yAxis": {"type": "log", "name": "", "axisLabel": {"formatter": "%,g KB"}},
        "series": [{"type": "line", "name": n, "encode": {"x": "accounts", "y": n}, "symbolSize": 8, "itemStyle": {"color": col}}
                   for n, col in [("Exact set", GRAY), ("HyperLogLog", RED)]]},
        height=330, alt="Memory of the exact set against HyperLogLog, log scale")

# ------------------------------------------------------------------------------------------------- Bloom
st.subheader("Bloom filter: the measured error is the one we asked for", anchor=False)
df = pd.DataFrame({"Accepted error": bloom.target_fpr * 100, "Measured error": bloom.measured_fpr * 100, "Missed reposts": bloom.false_negatives,
                   "Bits (m)": bloom.m_bits_formula, "Hash functions (k)": bloom.k, "Memory (MB)": bloom.bloom_bytes / 1e6, "Exact set (MB)": bloom.exact_bytes / 1e6})
left, right = st.columns([3, 2], gap="large")
left.dataframe(df, hide_index=True, alt="Bloom filter: accepted and measured error",
               column_config={"Accepted error": st.column_config.NumberColumn(format="%.1f%%"), "Measured error": st.column_config.NumberColumn(format="%.3f%%"),
                              "Bits (m)": st.column_config.NumberColumn(format="localized"), "Memory (MB)": st.column_config.NumberColumn(format="%.2f"),
                              "Exact set (MB)": st.column_config.NumberColumn(format="%.1f")})
with right:
    st.latex(r"m = \frac{-n \ln p}{(\ln 2)^2} = 9{,}585{,}059 \text{ bits}")
    st.latex(r"k = \frac{m}{n}\ln 2 = 6.64 \rightarrow 7")
    st.caption("For n = 1,000,000 posts and p = 1%, the setting used in Q1.")
