"""Machine learning: where it is used, what it adds, what it costs. Numbers: EvaluateModel (CSV files) + the live batches."""
import os

import pandas as pd
import streamlit as st

import rr

AMBER, INK, GRAY = "#d98a00", "#3c5a78", "#b4bec7"
cost, value, curve = rr.csv("stage_cost.csv"), rr.csv("ml_value.csv"), rr.csv("ml_thresholds.csv")
if cost is None or value is None or curve is None:
    st.info("Run `bash spark/submit.sh rumorradar.EvaluateModel` first.")
    st.stop()

ms = cost.set_index("steps").median_ms
model_ms = ms["lsh+model"] - ms["lsh"]
v = value.set_index("method")
only, both = v.loc["LSH only"], v.loc["LSH + model (p >= 0.7)"]
rumors = int(only.rumors)

st.header(f"Without the model we catch {int(only.hits)} of {rumors} posts with new rumors. With it, {int(both.hits)}.", anchor=False)
st.caption(f"Test: {int(only.tweets):,} tweets about 38 claims the model never saw in training.")

# ------------------------------------------------------------------------------------------------- what it adds
left, right = st.columns([3, 2], gap="large")
with left:
    names = {"urgency words (rule)": "Rule: urgency words", "LSH only": "LSH only", "LSH + model (p >= 0.7)": "LSH + model"}
    df = pd.DataFrame([{"method": label, "Rumor posts found": round(v.loc[k, "recall"], 2), "Flags that are right": round(v.loc[k, "precision"], 2)} for k, label in names.items()][::-1])
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "percent"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 60, "bottom": 4, "containLabel": True},
        "yAxis": {"type": "category"}, "xAxis": {"type": "value", "max": 1, "show": False},
        "series": [{"type": "bar", "encode": {"x": n, "y": "method"}, "barMaxWidth": 16, "itemStyle": {"color": c},
                    "label": {"show": True, "position": "right", "formatter": "percent"}}
                   for n, c in [("Flags that are right", GRAY), ("Rumor posts found", AMBER)]]},
        height=270, alt="Rumors found and correct flags, for a word rule, LSH alone, and LSH with the model")
with right:
    base = v.loc["flag everything", "precision"]
    st.markdown(f"""
LSH only knows what somebody already fact-checked. A **new** rumor has no entry to match, so LSH is blind to it.

The model learned how rumors are *written*. When it flags a post, it is right **{v.loc['model only (p >= 0.7)', 'precision']:.0%}** of the time.
Picking posts at random would be right {base:.0%} of the time.

It still misses most new-rumor posts, so its output goes to a person and is never published as a verdict.""")

# ------------------------------------------------------------------------------------------------- where it sits / cost
st.subheader(f"It adds {model_ms:.0f} ms to a 2,000-post batch, {model_ms / 2000:.1%} of the 2 seconds we have", anchor=False)
with open(os.path.join(rr.RESULTS, "stage_cost.csv"), encoding="utf-8") as f:
    if "PROVISIONAL" in f.readline():                   # EvaluateModel writes the file without this line
        st.warning("These times were measured on battery power. Plug the laptop in and run "
                   "`bash spark/submit.sh rumorradar.EvaluateModel part=cost` again.", icon=":material/battery_alert:")
left, right = st.columns([3, 2], gap="large")
with left:
    parts = [("Clean the Arabic", ms["normalize"], GRAY), ("LSH match", ms["lsh"], INK), ("ML model", model_ms, AMBER)]
    df = pd.DataFrame([{"batch": "2,000 posts", **{n: t for n, t, _ in parts}, "Free time": max(0, 2000 - sum(t for _, t, _ in parts))}])
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "item", "valueFormatter": "%,.0f ms"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 24, "bottom": 28, "containLabel": True},
        "yAxis": {"type": "category", "show": False}, "xAxis": {"type": "value", "max": 2000, "name": "milliseconds of the 2-second trigger", "nameLocation": "middle", "nameGap": 28},
        "series": [{"type": "bar", "stack": "s", "name": n, "encode": {"x": n, "y": "batch"}, "barWidth": 44,
                    "itemStyle": {"color": c, "borderRadius": 0, "borderColor": "#ffffff", "borderWidth": 1}}
                   for n, c in [(n, c) for n, _, c in parts] + [("Free time", "#eef2f5")]]},
        height=170, alt="Time of each step inside the two-second trigger; most of the trigger stays free")
    slow = ms["lsh+model_slow"] - ms["lsh"]
    st.caption(f"Median of {int(cost.rounds.iloc[0])} batches of 2,000 posts = 1,000 posts per second. The same model through Spark's own "
               f"`PipelineModel.transform` adds {slow:,.0f} ms.")
with right:
    st.markdown("""
**Four decisions keep it out of the way**

1. Training runs offline. The stream only loads finished weights.
2. Reposts leave before it, and its answer is only used when no checked claim matched.
3. The weights are broadcast once to every core. Scoring is one lookup and one sum per word.
4. Q2 is a separate query with its own Kafka topic, so counting accounts never runs the model.""")


@st.fragment(run_every=3)
def live_cost():
    recent = [b for b in rr.batches(30) if b.get("decide_ms") is not None]
    if not recent:
        return
    df = pd.DataFrame([{"at": b["at"], "Read and Bloom filter": b["read_bloom_ms"], "LSH and model": b["decide_ms"],
                        "Write to MongoDB": b["store_ms"], "Send to Q2": b["publish_ms"]} for b in recent])
    middle = df["LSH and model"].median()
    st.subheader(f"In the running stream: LSH and the model together take {middle:,.0f} ms per batch", anchor=False)
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "%,d ms"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 24, "bottom": 4, "containLabel": True},
        "xAxis": {"type": "time"}, "yAxis": {"type": "value", "axisLabel": {"formatter": "%,d ms"}},
        "series": [{"type": "bar", "stack": "s", "name": n, "encode": {"x": "at", "y": n}, "barMaxWidth": 14, "itemStyle": {"color": c, "borderRadius": 0}}
                   for n, c in [("Read and Bloom filter", GRAY), ("LSH and model", AMBER), ("Write to MongoDB", INK), ("Send to Q2", "#7fa1c4")]]},
        height=260, key="live_cost", alt="Time of the last batches, split by step")
    st.caption("The trigger is 2,000 ms. While the bars stay under it, the stream keeps up.")


live_cost()

# ------------------------------------------------------------------------------------------------- NLP or ML?
st.subheader("Is it NLP, machine learning, or neither?", anchor=False)
st.dataframe(pd.DataFrame([
    ("Cleaning Arabic, splitting into words, stop words", "NLP", "Q1, Spark functions", "Makes different spellings of a word equal"),
    ("TF-IDF: rare words weigh more", "NLP", "inside the model", "Turns a text into numbers"),
    ("Logistic regression", "Machine learning", "Q1, posts with no match", "Probability that a post reads like a rumor"),
    ("MinHash LSH", "Hashing, no learning", "Q1, every new post", "Finds a debunked claim with nearly the same words"),
    ("Bloom filter, HyperLogLog", "Probabilistic sketches", "Q1 and Q2", "Reposts, distinct accounts"),
], columns=["Part", "Kind", "Where", "Job"]), hide_index=True, alt="Which parts of the system are NLP, which are machine learning")

# ------------------------------------------------------------------------------------------------- threshold + words
left, right = st.columns(2, gap="large")
with left:
    st.subheader("Choose between fewer false alarms and more rumors", anchor=False)
    options = [round(float(t), 2) for t in curve.threshold if t <= 0.95]
    t = st.select_slider("Review threshold", options, value=min(options, key=lambda o: abs(o - float(rr.setting("pipeline", "likely_rumor", 0.7)))))
    row = curve[(curve.threshold - t).abs() < 0.001].iloc[0]
    st.markdown(f"At **{t:.2f}** the model flags **{int(row.flagged)}** of {int(row.tweets):,} tweets. **{int(row.hits)}** spread a rumor, "
                f"**{int(row.flagged - row.hits)}** are false alarms, and {int(row.rumors - row.hits)} rumor posts are missed.")
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "percent"},
        "dataset": {"source": curve[["threshold", "precision", "recall"]]},
        "grid": {"top": 40, "left": 8, "right": 24, "bottom": 28, "containLabel": True},
        "xAxis": {"type": "value", "min": 0.1, "max": 0.95, "name": "threshold", "nameLocation": "middle", "nameGap": 28},
        "yAxis": {"type": "value", "min": 0, "max": 1, "axisLabel": {"formatter": "percent"}},
        "series": [{"type": "line", "name": "Flags that are right", "encode": {"x": "threshold", "y": "precision"}, "showSymbol": False, "itemStyle": {"color": INK},
                    "markLine": {"symbol": "none", "data": [{"xAxis": t}], "label": {"show": False}}},
                   {"type": "line", "name": "Rumor posts found", "encode": {"x": "threshold", "y": "recall"}, "showSymbol": False, "itemStyle": {"color": AMBER}}]},
        height=280, key="curve", alt="Precision rises and recall falls as the threshold grows")
with right:
    st.subheader("Words that push a post towards rumor", anchor=False)
    words = list(rr.database().model_words.find({"tweets": {"$gte": 15}, "weight": {"$gt": 0}}).sort("weight", -1).limit(14))
    if words:
        st.echarts_chart({
            "tooltip": {"trigger": "item"}, "grid": {"top": 4, "left": 8, "right": 24, "bottom": 4, "containLabel": True},
            "dataset": {"source": pd.DataFrame([{"word": w["_id"], "weight": round(w["weight"], 2), "tweets": w["tweets"]} for w in words[::-1]])},
            "yAxis": {"type": "category", "axisLabel": {"fontSize": 14}}, "xAxis": {"type": "value", "show": False},
            "series": [{"type": "bar", "encode": {"x": "weight", "y": "word", "tooltip": ["weight", "tweets"]}, "barMaxWidth": 12, "itemStyle": {"color": AMBER}}]},
            height=400, alt="Words with the largest positive weight in the model")
        st.caption("Learned from COVID-19 tweets, so many words belong to that topic. On another crisis the model needs new labeled data.")
