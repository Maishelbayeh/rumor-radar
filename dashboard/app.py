"""Rumor Radar dashboard (Streamlit). Reads MongoDB; its controls change what the running system does.

Tabs
  Check a post      paste a text -> it is PUBLISHED to Kafka `posts` -> Q1 decides -> we poll MongoDB `posts` by _id
                    -> status, closest debunked claim + link, similarity, rumor probability, end-to-end time.
  Live spread       alerts, claims spreading right now (Q2 windows), spread curve of one claim.
  Stream            Q1 micro-batches: posts per batch, batch time vs trigger, latency; latest decisions.
  Insights          answers of the Spark SQL batch job (BatchAnalytics) stored in MongoDB `insights`.
  Approx vs exact   LSH / HyperLogLog / Bloom filter against the exact methods (EvaluateSketches CSV files).

Controls (sidebar)  similarity threshold and likely-rumor threshold (read by Q1 every batch), alert threshold
                    (read by Q2 every batch), replayer rate and burst (written to producer/control.txt).

Run (repo root):  .venv/Scripts/streamlit run dashboard/app.py
"""
import html
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st
from confluent_kafka import Producer
from pymongo import MongoClient

MONGO_URI = os.environ.get("RR_MONGO", "mongodb://localhost:27018")
KAFKA = os.environ.get("RR_KAFKA", "localhost:9092")
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTROL_FILE = os.path.join(REPO, "producer", "control.txt")
RESULTS = os.path.join(REPO, "evaluation", "results")

st.set_page_config(page_title="Rumor Radar", layout="wide")


# ----------------------------------------------------------------------------- connections
@st.cache_resource
def database():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)["rumor_radar"]


@st.cache_resource
def kafka_producer():
    return Producer({"bootstrap.servers": KAFKA})


db = database()


def rtl(text, size="1rem"):
    """Arabic text, right-to-left."""
    st.markdown(f'<div dir="rtl" style="text-align:right;font-size:{size}">{html.escape(text or "")}</div>',
                unsafe_allow_html=True)


def setting(doc_id, field, default):
    doc = db.settings.find_one({"_id": doc_id}) or {}
    return doc.get(field, default)


def set_setting(doc_id, field, key):
    db.settings.update_one({"_id": doc_id}, {"$set": {field: st.session_state[key]}}, upsert=True)


def send_control(command):
    """The replayer watches this file and runs every new line (same commands as its terminal)."""
    with open(CONTROL_FILE, "a", encoding="utf-8") as f:
        f.write(command + "\n")


# ----------------------------------------------------------------------------- sidebar: controls
with st.sidebar:
    st.header("Controls")
    st.caption("They change what the RUNNING system does: Q1 and Q2 read the thresholds at every micro-batch.")

    st.slider("Similarity threshold (LSH match)", 0.30, 0.90, float(setting("pipeline", "min_similarity", 0.5)), 0.05,
              key="min_sim", on_change=set_setting, args=("pipeline", "min_similarity", "min_sim"),
              help="Q1: a post is a known_rumor if its Jaccard similarity to a debunked claim is at least this.")
    st.slider("Likely-rumor threshold (model)", 0.50, 0.95, float(setting("pipeline", "likely_rumor", 0.7)), 0.05,
              key="likely", on_change=set_setting, args=("pipeline", "likely_rumor", "likely"),
              help="Q1: a post with no match is a likely_rumor if the model's rumor probability is at least this.")
    st.slider("Alert threshold (distinct accounts in 10 min)", 10, 500, int(setting("alerts", "alert_accounts", 50)), 10,
              key="alert", on_change=set_setting, args=("alerts", "alert_accounts", "alert"),
              help="Q2: alert when this many different accounts post the same claim inside one 10-minute window.")

    st.divider()
    st.subheader("Replayer")
    st.caption("Needs `producer/replayer.py` running (it reads producer/control.txt).")
    rate = st.number_input("Posts per second", 10, 2000, 100, 10)
    if st.button("Set rate"):
        send_control(f"rate {rate}")
        st.success(f"sent: rate {rate}")
    burst_n = st.slider("Burst size (reworded copies, one account each)", 50, 500, 200, 50)
    burst_claim = st.text_input("Claim id for the burst (empty = random)", "")
    if st.button("Inject burst"):
        send_control(f"burst {burst_n} {burst_claim}".strip())
        st.success(f"sent: burst {burst_n} {burst_claim}".strip())

    st.divider()
    auto = st.toggle("Auto-refresh live tabs (5 s)", value=True)

st.title("Rumor Radar")
st.caption("Arabic posts are matched against claims already debunked by Arabic fact-checkers (AraFacts); "
           "the rest get a rumor probability; spread is counted per claim in 10-minute windows.")

tab_check, tab_live, tab_stream, tab_insights, tab_eval = st.tabs(
    ["Check a post", "Live spread", "Stream", "Insights (Spark SQL)", "Approx vs exact"])

STATUS_TEXT = {
    "known_rumor": ("Known rumor", "red", "It repeats a claim that fact-checkers already debunked (MinHash LSH match)."),
    "likely_rumor": ("Likely new rumor", "orange", "No known claim matches, but the model gives a high rumor probability: send to a human fact-checker."),
    "unknown": ("No signal", "gray", "No known claim matches and the rumor probability is below the threshold."),
    "duplicate": ("Repost (skipped)", "blue", "The same account already posted the same text: the Bloom filter caught it, so it skipped matching and spread counting."),
}

# ----------------------------------------------------------------------------- tab 1: check a post
with tab_check:
    st.subheader("Paste a post: it goes through the real pipeline (Kafka -> Spark Q1 -> MongoDB)")
    if "visitor" not in st.session_state:
        st.session_state.visitor = "visitor_" + uuid.uuid4().hex[:6]    # one simulated account per browser session

    if st.button("Fill with a reworded debunked claim"):
        claim = next(db.claims.aggregate([{"$match": {"label": "False"}}, {"$sample": {"size": 1}}]), None)
        if claim:
            words = claim["claim"].split()
            if len(words) > 6:
                del words[random.randrange(len(words))]                 # drop a word
            st.session_state.post_text = random.choice(["عاجل: ", "انتشر خبر أن ", "يقولون إن "]) + " ".join(words)
    text = st.text_area("Post text (Arabic)", key="post_text", height=110)

    if st.button("Check", type="primary", disabled=not (text or "").strip()):
        post_id = f"dash-{uuid.uuid4().hex[:12]}"
        now = datetime.now(timezone.utc)
        msg = {"post_id": post_id, "author_id": st.session_state.visitor, "text": text,
               "event_time": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", "type": "post",
               "orig_post_id": None, "sent_at_ms": int(now.timestamp() * 1000), "truth": None}
        p = kafka_producer()
        p.produce("posts", key=msg["author_id"], value=json.dumps(msg, ensure_ascii=False).encode("utf-8"))
        p.flush(5)
        t0 = time.time()
        doc = None
        with st.spinner("Published to Kafka `posts`. Waiting for Q1 to decide (next micro-batch)..."):
            while time.time() - t0 < 40:
                doc = db.posts.find_one({"_id": post_id})            # _id index: one lookup every 0.5 s
                if doc:
                    break
                time.sleep(0.5)
        if not doc:
            st.error("No result after 40 s. Is Q1 (RunAll) running and writing to MongoDB?")
        else:
            label, color, why = STATUS_TEXT.get(doc.get("status"), (doc.get("status"), "gray", ""))
            st.markdown(f"### :{color}[{label}]")
            st.write(why)
            c1, c2, c3 = st.columns(3)
            match = doc.get("match") or {}
            c1.metric("Similarity to closest debunked claim", f"{match.get('similarity', 0):.2f}" if match else "no candidate")
            c2.metric("Rumor probability (model)", f"{doc['rumor_prob']:.2f}" if doc.get("rumor_prob") is not None else "not needed")
            c3.metric("End-to-end time", f"{(time.time() - t0):.1f} s", help="Kafka -> Spark Q1 micro-batch -> MongoDB -> this page")
            if match:
                claim = db.claims.find_one({"_id": match["claim_id"]}) or {}
                st.markdown(f"**Closest known claim** `{match['claim_id']}` — label **{claim.get('label')}**, "
                            f"debunked by **{claim.get('source')}**")
                rtl(claim.get("claim"), "1.1rem")
                if claim.get("source_url"):
                    st.markdown(f"[Read the debunk]({claim['source_url']})")
            st.markdown("**Normalized text used for matching**")
            rtl(doc.get("text_norm"))
            st.caption(f"post_id {post_id} · account {st.session_state.visitor} · Kafka partition {doc.get('kafka_partition')}")


# ----------------------------------------------------------------------------- tab 2: live spread
@st.fragment(run_every=5 if auto else None)
def live_spread():
    threshold = int(setting("alerts", "alert_accounts", 50))
    left, right = st.columns([1, 1])
    with left:
        st.subheader("Alerts")
        alerts = list(db.alerts.find().sort("alerted_at", -1).limit(10))    # index alerted_at
        if not alerts:
            st.info("No alert yet. Inject a burst from the sidebar.")
        for a in alerts:
            claim = db.claims.find_one({"_id": a["claim_id"]}, {"claim": 1, "source": 1}) or {}
            st.markdown(f"**{a['claim_id']}** — **{a['accounts']}** distinct accounts, {a['posts']} posts, "
                        f"window from {a['window_start']:%H:%M} UTC ({claim.get('source', '')})")
            rtl(claim.get("claim"))
    with right:
        st.subheader("Spreading now (latest 10-minute windows)")
        newest = db.claim_windows.find_one(sort=[("window_start", -1)])     # index window_start
        if not newest:
            st.info("No claim windows yet. Start RunAll and the replayer.")
            return
        since = newest["window_start"] - timedelta(minutes=1)
        rows = list(db.claim_windows.find({"window_start": {"$gte": since}}).sort("accounts", -1).limit(10))
        now_df = pd.DataFrame([{"claim_id": r["claim_id"], "accounts (HLL)": r["accounts"], "posts": r["posts"],
                                "window": f"{r['window_start']:%H:%M}-{r['window_end']:%H:%M}", "alert": r["accounts"] >= threshold}
                               for r in rows])
        st.dataframe(now_df, hide_index=True, width="stretch")

    st.subheader("Spread curve of one claim")
    options = list(dict.fromkeys([a["claim_id"] for a in alerts] + [r["claim_id"] for r in rows]))
    chosen = st.selectbox("Claim", options, key="curve_claim") if options else None
    if chosen:
        wins = list(db.claim_windows.find({"claim_id": chosen}).sort("window_start", 1))   # index (claim_id, window_start)
        df = pd.DataFrame([{"window_start": w["window_start"], "accounts": w["accounts"], "posts": w["posts"]} for w in wins])
        long = df.melt("window_start", ["accounts", "posts"], var_name="count", value_name="value")
        line = alt.Chart(long).mark_line(point=True).encode(x=alt.X("window_start:T", title="window start (UTC)"),
                                                            y=alt.Y("value:Q", title="in the 10-minute window"), color="count:N")
        rule = alt.Chart(pd.DataFrame({"y": [threshold]})).mark_rule(strokeDash=[6, 4], color="red").encode(y="y:Q")
        st.altair_chart(line + rule, width="stretch")
        claim = db.claims.find_one({"_id": chosen}) or {}
        rtl(claim.get("claim"))
        st.caption(f"Red dashed line = alert threshold ({threshold} accounts). Each point is one sliding window (10 min, every 1 min).")


with tab_live:
    live_spread()


# ----------------------------------------------------------------------------- tab 3: stream
@st.fragment(run_every=5 if auto else None)
def stream_health():
    batches = list(db.q1_batches.find().sort("at", -1).limit(60))          # index at
    if not batches:
        st.info("No micro-batch yet.")
        return
    df = pd.DataFrame(batches).sort_values("at")
    last = batches[0]
    c = st.columns(5)
    c[0].metric("Posts in last batch", last["posts"])
    c[1].metric("Input rate", f"{last['posts'] / (last['trigger_ms'] / 1000):.0f} posts/s")
    c[2].metric("Batch time / trigger", f"{last['duration_ms'] / 1000:.1f} s / {last['trigger_ms'] / 1000:.0f} s")
    c[3].metric("Latency p50", f"{last['latency_p50_ms'] / 1000:.1f} s", help="replayer sent -> Q1 decided")
    c[4].metric("Reposts skipped (last 60 batches)", int(df["duplicates"].sum()), help="caught by the Bloom filter")
    st.altair_chart(alt.Chart(df).mark_bar().encode(x=alt.X("at:T", title="time"), y=alt.Y("posts:Q", title="posts per micro-batch")),
                    width="stretch")
    timing = df.melt("at", ["duration_ms", "trigger_ms", "latency_p50_ms"], var_name="what", value_name="ms")
    st.altair_chart(alt.Chart(timing).mark_line().encode(x="at:T", y=alt.Y("ms:Q", title="milliseconds"), color="what:N"),
                    width="stretch")
    st.caption("If batch time stays above the trigger, Q1 falls behind the stream and latency grows.")

    since = datetime.now(timezone.utc) - timedelta(minutes=2)
    counts = list(db.posts.aggregate([{"$match": {"processed_at": {"$gte": since}}},
                                      {"$group": {"_id": "$status", "n": {"$sum": 1}}}]))
    if counts:
        st.write("Decisions in the last 2 minutes: " + ", ".join(f"**{c['_id']}** {c['n']}" for c in counts))
    latest = list(db.posts.find({}, {"status": 1, "match": 1, "rumor_prob": 1, "text": 1, "type": 1})
                  .sort("processed_at", -1).limit(12))
    st.dataframe(pd.DataFrame([{"status": p.get("status"), "type": p.get("type"),
                                "claim": (p.get("match") or {}).get("claim_id"),
                                "similarity": (p.get("match") or {}).get("similarity"),
                                "rumor_prob": p.get("rumor_prob"), "text": (p.get("text") or "")[:90]} for p in latest]),
                 hide_index=True, width="stretch")


with tab_stream:
    stream_health()


# ----------------------------------------------------------------------------- tab 4: insights (batch)
with tab_insights:
    st.subheader("Spark SQL over the stored data")
    st.caption("Computed by `bash spark/submit.sh rumorradar.BatchAnalytics` (reads MongoDB with the Spark connector, "
               "writes the answers to `insights`).")
    titles = {"top_claims": "Most recycled debunked claims", "by_source": "Debunks that come back, per fact-checking platform",
              "status_by_type": "How Q1 decided, per post type", "peak_windows": "Busiest 10-minute window of each claim",
              "hll_check": "Q2's HyperLogLog vs exact COUNT(DISTINCT) on the stored posts", "throughput": "Q1 micro-batches"}
    docs = {d["_id"]: d for d in db.insights.find()}
    if not docs:
        st.info("No insights yet: run BatchAnalytics after the stream has produced data.")
    for key, title in titles.items():
        if key in docs:
            st.markdown(f"**{title}** · computed {docs[key]['computed_at']:%Y-%m-%d %H:%M} UTC")
            st.dataframe(pd.DataFrame(docs[key]["rows"]), hide_index=True, width="stretch")


# ----------------------------------------------------------------------------- tab 5: approximate vs exact
def csv(name):
    path = os.path.join(RESULTS, name)
    return pd.read_csv(path, comment="#") if os.path.exists(path) else None


with tab_eval:
    st.caption("From `bash spark/submit.sh rumorradar.EvaluateSketches` (CSV files in evaluation/results).")
    lsh, cost, curve, hll, bloom = (csv(n) for n in
                                    ["lsh_vs_exact.csv", "lsh_cost.csv", "lsh_scurve.csv", "hll_vs_exact.csv", "bloom_vs_exact.csv"])
    st.subheader("MinHash LSH (b = 20, r = 4) vs comparing every post with every claim")
    if lsh is not None:
        st.dataframe(lsh, hide_index=True, width="stretch")
        st.dataframe(cost, hide_index=True, width="stretch")
        c = curve.assign(j=(curve.j_from + curve.j_to) / 2).melt("j", ["measured_p_candidate", "theory_p_candidate"],
                                                                 var_name="curve", value_name="P(candidate)")
        st.altair_chart(alt.Chart(c).mark_line(point=True).encode(x=alt.X("j:Q", title="exact Jaccard similarity"),
                                                                  y="P(candidate):Q", color="curve:N"),
                        width="stretch")
        st.caption("Theory: 1 - (1 - J^4)^20, threshold (1/20)^(1/4) ≈ 0.47.")

    st.subheader("HyperLogLog (approx_count_distinct) vs countDistinct")
    if hll is not None:
        rsd = st.select_slider("Target relative standard deviation (rsd)", sorted(hll.rsd.unique()), value=0.02)
        h = hll[hll.rsd == rsd].copy()
        h["error %"] = (h.rel_error * 100).round(2)
        h["expected ± %"] = (h.expected_std_error * 100).round(2)
        h["exact MB"] = (h.exact_bytes / 1e6).round(2)
        h["HLL KB"] = (h.hll_bytes / 1e3).round(1)
        st.dataframe(h[["distinct", "registers", "exact", "approx", "error %", "expected ± %", "exact MB", "HLL KB",
                        "exact_ms", "approx_ms"]], hide_index=True, width="stretch")
        st.caption("m = 2^ceil(2·log2(1.106 / rsd)) registers; standard error ≈ 1.04 / √m. "
                   "Q2 uses rsd = 0.02 -> m = 4,096 (the proposal's 2,704 rounded up to a power of 2).")

    st.subheader("Bloom filter vs an exact set (1,000,000 keys)")
    if bloom is not None:
        p = st.select_slider("Target false-positive rate p", sorted(bloom.target_fpr.unique()), value=0.01)
        b = bloom[bloom.target_fpr == p].iloc[0]
        c = st.columns(4)
        c[0].metric("Bits m = -n ln p / (ln 2)^2", f"{int(b.m_bits_formula):,}")
        c[1].metric("Hash functions k", int(b.k))
        c[2].metric("Measured false-positive rate", f"{b.measured_fpr * 100:.3f} %", f"target {p * 100:.1f} %", delta_color="off")
        c[3].metric("Memory", f"{b.bloom_bytes / 1e6:.2f} MB", f"exact set {b.exact_bytes / 1e6:.1f} MB", delta_color="off")
