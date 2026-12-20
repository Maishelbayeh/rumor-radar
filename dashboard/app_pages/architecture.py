"""Architecture: the data flow with live numbers (this page is also the architecture slide), and the event at every stage."""
import json

import streamlit as st

import rr
import widgets

# box id -> (title, what it does, why it is built this way)
PARTS = {
    "posts": ("Posts", "Real Arabic tweets (ArCOV19) sent again as a live stream, 50 to 2,000 per second, with shares, late posts and rumor waves.",
              "A replayed stream can be repeated and its speed can be changed, so the system can be measured."),
    "kposts": ("Kafka topic `posts`", "Holds every post until Spark reads it. 6 partitions, key = `author_id`.",
               "If Spark stops, posts wait here. The key keeps each account's posts in order, and thousands of accounts spread the load over the 6 partitions."),
    "q1": ("Spark Q1: decide", "Takes the new posts every 2 seconds and gives each one a status: known rumor, verified true, needs review, repost or no signal.",
           "The cheapest check runs first. Each step only sees the posts the step before could not settle."),
    "clean": ("Clean Arabic", "Same spelling for أ إ آ, ة and ى; removes marks, links, mentions and emoji.",
              "Without it, two spellings of one word count as two different words and the match is lost."),
    "bloom": ("Bloom filter", "Same account and same text as before? Then it is a repost and skips the rest.",
              "Fixed 1.2 MB for a million posts, instead of 60 MB for an exact set. Wrong in 1% of the cases, never misses a repost."),
    "lsh": ("MinHash LSH", "Finds the closest of 6,222 fact-checked claims, even when some words changed.",
            "20 bands of 4 hashes. Only claims that share a band are compared, so a post is compared with 0.2 claims on average, not 6,222."),
    "model": ("ML model", "Logistic regression gives a rumor probability to posts that match no known claim.",
              "It sits last, only adds a lookup and a sum per word, and its weights are broadcast once. The Machine learning page shows the cost."),
    "matched": ("Kafka topic `matched`", "Only the posts that repeat a known rumor. 3 partitions, key = `claim_id`.",
                "It separates the two queries: Q2 never repeats the matching, and a slow Q2 cannot hold Q1."),
    "q2": ("Spark Q2: count (stateful)", "For each claim: posts and distinct accounts in 10-minute windows that slide every minute. Watermark 5 minutes, update mode.",
           "Distinct accounts come from HyperLogLog: 3.3 KB per window whatever the size. One account posting 200 times is not spread."),
    "alerts": ("Alerts", "Written when a window reaches the number of accounts chosen in the sidebar.",
               "Kafka topic `alerts` for other services, MongoDB for this dashboard."),
    "mongo": ("MongoDB", "One document per post with its match embedded; claims are referenced by id. Every run has its own collections.",
              "The match belongs to one post, so it is embedded. 6,222 claims are shared by all posts, so they are stored once."),
    "dash": ("Dashboard", "Reads its numbers from MongoDB. The sidebar writes back: thresholds to MongoDB, stream commands to the replayer.",
             "Spark reads the thresholds at every batch, so a slider changes the next decisions."),
    "archive": ("Fact-check archive", "AraFacts: 6,222 claims from Misbar, Fatabyyano, AFP, Verify-sy and Maharat News.",
                "Turned into the LSH index once, before the stream (`BuildClaimIndex`)."),
    "train": ("Model training", "Runs once, offline (`TrainRumorModel`), on 9,414 labeled tweets.",
              "Training is slow, so it never runs inside the stream. The stream only loads the finished weights."),
}


@st.fragment(run_every=2)
def diagram():
    batches, total = rr.batches(15), rr.totals()
    live = rr.is_live() and batches and (rr.utcnow() - batches[-1]["at"]).total_seconds() < 10
    speed = known = 0.0
    if live and len(batches) > 1:
        seconds = max(2.0, (batches[-1]["at"] - batches[0]["at"]).total_seconds())
        speed = sum(b["posts"] for b in batches[1:]) / seconds
        known = sum(b["known_rumor"] for b in batches[1:]) / seconds
    q2 = rr.coll("q2_batches").find_one(sort=[("at", -1)])
    alerts = rr.coll("alerts").estimated_document_count()
    node = widgets.flow(
        numbers={"posts": f"{speed:,.0f} /s", "kposts": f"{speed:,.0f} /s",
                 "q1": f"{batches[-1]['duration_ms'] / 1000:.1f} s for the last batch" if batches else "",
                 "matched": f"{known:,.1f} /s", "q2": f"{q2['windows_updated']} windows" if q2 else "",
                 "alerts": f"{alerts}", "mongo": f"{total['posts']:,}", "dash": "this page"},
        rates={"rate": speed, "known": known, "alerts": 1 if live and alerts else 0, "screen": 1 if live else 0}, key="flow")
    title, what, why = PARTS[node]
    with st.container(border=True):
        st.subheader(title, anchor=False)
        left, right = st.columns(2, gap="large")
        left.markdown(what)
        right.markdown(f"**Why:** {why}")


st.header("From a post to an alert", anchor=False)
st.caption("The moving dots are posts. Click any box to see what it does and why.")
diagram()

st.subheader("The event at every stage", anchor=False)
stage = st.segmented_control("Stage", ["Kafka: posts", "MongoDB: posts", "Kafka: matched", "MongoDB: claim_windows", "Kafka: alerts"],
                             default="Kafka: posts", required=True, label_visibility="collapsed")
NOTES = {
    "Kafka: posts": "What arrives. `event_time` drives the windows, `sent_at_ms` measures latency. `truth` is the dataset label, kept for evaluation; the pipeline never uses it.",
    "MongoDB: posts": "The same post after Q1: cleaned text, the embedded match, and the decision.",
    "Kafka: matched": "Much smaller: Q2 only needs who, which claim and when.",
    "MongoDB: claim_windows": "Many posts became one document per claim and window. It is replaced while the window grows.",
    "Kafka: alerts": "One message when a claim crosses the alert level.",
}
left, right = st.columns([3, 2], gap="large")
with right:
    st.markdown(NOTES[stage])
    st.button("Load the newest one", icon=":material/refresh:")
with left:
    try:
        if stage.startswith("Kafka"):
            topic = stage.split(": ")[1]
            m = rr.last_message(topic)
            if m:
                value = m["value"]
                right.caption(f"Read from Kafka now: partition {m['partition']} of {m['partitions']}, offset {m['offset']:,}, key `{m['key']}`")
            else:
                value = None
        elif stage == "MongoDB: posts":
            value = rr.coll("posts").find_one({"status": "known_rumor"}, sort=[("processed_at", -1)])
        else:
            value = rr.coll("claim_windows").find_one(sort=[("window_start", -1), ("accounts", -1)])
        if value:
            st.code(json.dumps(value, ensure_ascii=False, indent=2, default=str), language="json", wrap_lines=True)
        else:
            st.info("Nothing here yet.")
    except Exception as e:
        st.error(f"Could not read it: {e}")
