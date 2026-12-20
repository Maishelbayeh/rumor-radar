"""Insights: what the stored posts of the chosen run tell a fact-checker. Every title is the finding, computed from the data.

The findings use MongoDB aggregations (cached 20 s). The last section shows the Spark SQL batch job (BatchAnalytics):
its button asks RunAll to run it on the current run, next to the stream.
"""
import pandas as pd
import streamlit as st

import rr

INK, RED, GRAY = "#3c5a78", "#c5281c", "#b4bec7"
GRID = {"top": 10, "left": 8, "right": 60, "bottom": 4, "containLabel": True}


@st.cache_data(ttl=20, show_spinner="Reading the stored posts")
def load(run):
    """All aggregations of this page. `run` is only the cache key: rr.coll() uses the chosen run."""
    posts = rr.coll("posts")
    # rumor waves we launched ourselves are left out: they would decide which claim and which platform "wins"
    known = {"$match": {"status": "known_rumor", "type": {"$ne": "burst"}}}
    claims = list(posts.aggregate([
        known,
        {"$group": {"_id": "$match.claim_id", "posts": {"$sum": 1}, "accounts": {"$addToSet": "$author_id"},
                    "wordings": {"$addToSet": "$text_norm"}}},
        {"$project": {"posts": 1, "accounts": {"$size": "$accounts"}, "wordings": {"$size": "$wordings"}}},
        {"$sort": {"accounts": -1}}], allowDiskUse=True))
    similarity = list(posts.aggregate([
        {"$match": {"match.similarity": {"$gt": 0}}},
        {"$group": {"_id": {"$floor": {"$multiply": ["$match.similarity", 20]}}, "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]))
    queue = list(posts.aggregate([
        {"$match": {"status": "likely_rumor"}},
        {"$group": {"_id": "$text_norm", "text": {"$first": "$text"}, "accounts": {"$addToSet": "$author_id"},
                    "prob": {"$first": "$rumor_prob"}}},
        {"$project": {"text": 1, "prob": 1, "accounts": {"$size": "$accounts"}}},
        {"$sort": {"accounts": -1, "prob": -1}}, {"$limit": 50}], allowDiskUse=True))
    archive = {d["_id"]: d["n"] for d in rr.database().claims.aggregate([{"$group": {"_id": "$source", "n": {"$sum": 1}}}])}
    alerts = []
    for a in rr.coll("alerts").find().sort("alerted_at", 1).limit(50):
        wave = posts.find_one({"match.claim_id": a["claim_id"], "type": "burst", "processed_at": {"$lte": a["alerted_at"]}},
                              sort=[("event_time", 1)])                  # first post of the wave that raised this alert
        if wave:
            alerts.append({"claim_id": a["claim_id"], "accounts": a["accounts"],
                           "seconds": (a["alerted_at"] - wave["event_time"]).total_seconds()})
    return claims, similarity, queue, archive, alerts


total = rr.totals()
if not total["posts"]:
    rr.no_data()
    st.stop()
claims, similarity, queue, archive, alerts = load(rr.run_id())
st.caption(f"From the {total['posts']:,} posts stored in this run. Refreshed at most every 20 seconds.")

# ------------------------------------------------------------------------------------------------- 1. what needs attention
st.header(f"People need to read {total['likely_rumor'] / total['posts']:.1%} of the posts, not all of them", anchor=False)
left, right = st.columns([3, 2], gap="large")
with left:
    df = pd.DataFrame([{"what": rr.STATUS[s][0], "posts": total[s]} for s in ("unknown", "duplicate", "verified_true", "likely_rumor", "known_rumor")])
    st.echarts_chart({
        "tooltip": {"trigger": "item", "valueFormatter": "%,d posts"}, "grid": GRID, "dataset": {"source": df},
        "yAxis": {"type": "category"}, "xAxis": {"type": "value", "show": False},
        "series": [{"type": "bar", "encode": {"x": "posts", "y": "what"}, "barMaxWidth": 22, "colorBy": "data",
                    "color": [rr.STATUS[s][1] for s in ("unknown", "duplicate", "verified_true", "likely_rumor", "known_rumor")],
                    "label": {"show": True, "position": "right", "formatter": "%,d"}}]},
        height=230, alt="Posts of this run by decision")
with right:
    st.markdown(f"**{total['known_rumor']:,}** posts were answered automatically with an existing fact-check. "
                f"**{total['duplicate']:,}** reposts were skipped. The model put **{total['likely_rumor']:,}** posts "
                "in the review queue below.")

# ------------------------------------------------------------------------------------------------- 2. rewording + 3. sources
left, right = st.columns(2, gap="large")
with left:
    many = max(claims, key=lambda c: c["wordings"], default=None)
    if many:
        st.subheader(f"One rumor circulated in {many['wordings']:,} different wordings", anchor=False)
        top = sorted(claims, key=lambda c: c["wordings"])[-8:]
        df = pd.DataFrame([{"claim": c["_id"], "wordings": c["wordings"], "posts": c["posts"]} for c in top])
        st.echarts_chart({
            "tooltip": {"trigger": "item"}, "grid": GRID, "dataset": {"source": df},
            "yAxis": {"type": "category"}, "xAxis": {"type": "value", "show": False},
            "series": [{"type": "bar", "encode": {"x": "wordings", "y": "claim", "tooltip": ["wordings", "posts"]}, "barMaxWidth": 16,
                        "itemStyle": {"color": INK}, "label": {"show": True, "position": "right"}}]},
            height=280, alt="Different wordings per debunked claim, for the eight most reworded claims")
        rr.arabic(rr.claim(many["_id"]).get("claim"))
        st.caption(f"{many['_id']}: an exact text search finds one wording at a time. MinHash LSH linked all of them to one claim. Launched waves are not counted.")
with right:
    by_source = {}
    for c in claims:
        source = rr.claim(c["_id"]).get("source", "?")
        by_source[source] = by_source.get(source, 0) + c["posts"]
    if by_source:
        all_posts, all_claims = sum(by_source.values()), sum(archive.values())
        df = pd.DataFrame([{"source": s, "Share of the archive": round(archive[s] / all_claims, 2),
                            "Share of rumors caught": round(by_source.get(s, 0) / all_posts, 2)} for s in archive])
        df = df.sort_values("Share of rumors caught")
        lead = df.iloc[-1]
        st.subheader(f"{lead['source']} holds {lead['Share of the archive']:.0%} of the fact-checks and "
                     f"{lead['Share of rumors caught']:.0%} of the catches", anchor=False)
        st.echarts_chart({
            "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis", "valueFormatter": "percent"},
            "grid": {**GRID, "top": 36}, "dataset": {"source": df},
            "yAxis": {"type": "category"}, "xAxis": {"type": "value", "show": False},
            "series": [{"type": "bar", "encode": {"x": name, "y": "source"}, "barMaxWidth": 12, "itemStyle": {"color": colour},
                        "label": {"show": True, "position": "right", "formatter": "percent"}}
                       for name, colour in [("Share of the archive", GRAY), ("Share of rumors caught", INK)]]},
            height=280, alt="Share of the fact-check archive against share of caught rumors, per platform")
        st.caption("No single platform covers the rumors that come back, so the system uses five. Launched waves are not counted.")

# ------------------------------------------------------------------------------------------------- 4. threshold + 5. alert time
left, right = st.columns(2, gap="large")
with left:
    now = float(rr.setting("pipeline", "min_similarity", 0.5))
    st.subheader("What a stricter or looser threshold would catch", anchor=False)
    try_at = st.slider("Try a similarity threshold", 0.30, 0.90, now, 0.05,
                       help="Only a what-if on the stored posts. The slider in the sidebar changes the live system.")
    df = pd.DataFrame([{"similarity": f"{d['_id'] * 0.05:.2f}", "from": d["_id"] * 0.05, "posts": d["n"]} for d in similarity])
    if len(df):
        caught = int(df[df["from"] >= try_at - 1e-6].posts.sum())
        at_now = int(df[df["from"] >= now - 1e-6].posts.sum())
        df["Caught"], df["Not caught"] = df.posts.where(df["from"] >= try_at - 1e-6, 0), df.posts.where(df["from"] < try_at - 1e-6, 0)
        st.echarts_chart({
            "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis"}, "grid": {**GRID, "top": 36, "right": 8},
            "dataset": {"source": df[["similarity", "Caught", "Not caught"]]},
            "xAxis": {"type": "category", "name": ""}, "yAxis": {"type": "value"},
            "series": [{"type": "bar", "stack": "s", "name": n, "encode": {"x": "similarity", "y": n},
                        "itemStyle": {"color": c, "borderRadius": 0}} for n, c in [("Caught", RED), ("Not caught", GRAY)]]},
            height=250, key="what_if", alt="Posts with a candidate claim, by similarity")
        st.caption(f"At {try_at:.2f}: {caught:,} posts match a checked claim."
                   + (f" That is {caught - at_now:+,} compared with the live setting, {now:.2f}." if caught != at_now else " This is the live setting."))
with right:
    if alerts:
        df = pd.DataFrame(alerts)
        st.subheader(f"A rumor wave raises an alert after {df.seconds.median():.0f} seconds", anchor=False)
        df["wave"] = [f"{i + 1}. {c}" for i, c in enumerate(df.claim_id)]
        st.echarts_chart({
            "tooltip": {"trigger": "item"}, "grid": GRID, "dataset": {"source": df[["wave", "seconds", "accounts"]].round(0)},
            "yAxis": {"type": "category", "inverse": True}, "xAxis": {"type": "value", "show": False},
            "series": [{"type": "bar", "encode": {"x": "seconds", "y": "wave", "tooltip": ["seconds", "accounts"]}, "barMaxWidth": 16,
                        "itemStyle": {"color": INK}, "label": {"show": True, "position": "right", "formatter": "%d s"}}]},
            height=max(120, 60 + 26 * len(df)), alt="Seconds from the first post of each wave to its alert")
        st.caption("From the first post of the wave to the alert. Includes the time until enough accounts have posted.")
    else:
        st.subheader("No rumor wave has raised an alert in this run", anchor=False)
        st.markdown("Press **Launch a rumor wave** in the sidebar, then come back in a minute.")

# ------------------------------------------------------------------------------------------------- 6. review queue
st.subheader("The review queue: what a fact-checker should open first", anchor=False)
st.caption("Posts that match no known claim but read like a rumor. Sorted by how many accounts posted them. A suggestion, not a verdict.")
if queue:
    st.dataframe(pd.DataFrame([{"Accounts": q["accounts"], "Rumor probability": q["prob"], "Post": q["text"]} for q in queue]),
                 hide_index=True, height=300, alt="Posts waiting for a human decision",
                 column_config={"Accounts": st.column_config.NumberColumn(width="small"),
                                "Rumor probability": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f", width="small"),
                                "Post": st.column_config.TextColumn(width="large")})

# ------------------------------------------------------------------------------------------------- 7. Spark SQL
st.divider()


@st.fragment(run_every=3)
def spark_sql():
    """Button -> MongoDB `requests` -> RunAll runs BatchAnalytics in its own pool -> results in `insights_<run>`."""
    doc = rr.run_doc()
    with st.container(horizontal=True, vertical_alignment="center"):
        st.subheader("The same data through Spark SQL", anchor=False)
        waiting = rr.database().requests.find_one({"_id": "analyse"}) is not None or doc.get("analysis") == "running"
        if st.button("Running next to the stream" if waiting else "Run Spark SQL now", icon=":material/database:",
                     disabled=waiting or not rr.is_live()):
            rr.database().requests.replace_one({"_id": "analyse"}, {"_id": "analyse", "at": rr.utcnow()}, upsert=True)
            st.rerun(scope="fragment")
    if doc.get("analysis") == "failed":
        st.error("The last analysis failed. The Spark terminal shows why.")
    titles = {"top_claims": "Most recycled claims", "by_source": "Per platform", "status_by_type": "Decisions per post type",
              "peak_windows": "Busiest window of each claim", "hll_check": "HyperLogLog vs exact, on the stream", "throughput": "Throughput"}
    found = {d["_id"]: d for d in rr.coll("insights").find()}
    names = [k for k in titles if k in found]
    if not names:
        st.caption("Not computed for this run yet.")
        return
    which = st.segmented_control("Question", names, format_func=titles.get, default=names[0], required=True, label_visibility="collapsed")
    d = found[which]
    time_text = f" · {d['ms'] / 1000:.1f} s" if d.get("ms") else ""
    st.caption(f"Computed {d['computed_at']:%d %b %H:%M:%S} UTC{time_text}")
    st.dataframe(pd.DataFrame(d["rows"]), hide_index=True, alt=titles[which])
    if d.get("sql"):
        with st.expander("The SQL"):
            st.code(d["sql"], language="sql")


spark_sql()

# ------------------------------------------------------------------------------------------------- 8. runs
if len(rr.runs()) > 1:
    st.subheader("Runs side by side", anchor=False)
    rows = []
    for r in rr.runs()[:10]:
        agg = next(rr.database()[f"q1_batches_{r['_id']}"].aggregate([{"$group": {
            "_id": None, "posts": {"$sum": "$posts"}, "known": {"$sum": "$known_rumor"}, "review": {"$sum": "$likely_rumor"},
            "latency": {"$median": {"input": "$latency_p50_ms", "method": "approximate"}}}}]), None)
        if agg:
            rows.append({"Run": r["_id"], "Started (UTC)": f"{r['started_at']:%d %b %H:%M}", "Posts": agg["posts"],
                         "Known rumors": agg["known"], "To review": agg["review"],
                         "Alerts": rr.database()[f"alerts_{r['_id']}"].estimated_document_count(),
                         "Median latency (s)": round(agg["latency"] / 1000, 2)})
    st.dataframe(pd.DataFrame(rows), hide_index=True, alt="Totals of the last runs")
