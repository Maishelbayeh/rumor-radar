"""Shared helpers of the dashboard: MongoDB (which run are we looking at?), Kafka, the replayer, status colours.

A RUN is one live session (see spark/.../Runs.scala). Run r7 has its own collections: posts_r7, alerts_r7, ...
Every page asks `coll("posts")` and gets the collection of the run chosen in the sidebar.
"""
import html
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, Producer, TopicPartition
from pymongo import MongoClient

# ---- the desk palette. Pages and the two drawings all read these, so there is one place to change a colour.
INK = "#1f1c17"        # text, and the only "button" colour
PAPER = "#fbf9f5"      # page
PANEL = "#f1ece1"      # sidebar, fills
RULE = "#ddd5c5"       # hairlines
MUTED = "#6b655a"      # captions, secondary numbers
RED = "#b2271c"        # alert, known rumor
AMBER = "#a96f00"      # needs review
BLUE = "#2f5d8a"       # links, neutral series
GREEN = "#3f6b4a"      # verified true

MONGO_URI = os.environ.get("RR_MONGO", "mongodb://localhost:27018")
KAFKA = os.environ.get("RR_KAFKA", "localhost:9092")
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTROL_FILE = os.path.join(REPO, "producer", "control.txt")
RESULTS = os.path.join(REPO, "evaluation", "results")

# status -> (name on screen, colour, what it means). The colour of a status is the same on every page.
STATUS = {
    "known_rumor": ("Known rumor", RED, "Repeats a claim that fact-checkers already debunked."),
    "likely_rumor": ("Needs review", AMBER, "No known claim matches, but the model says it reads like a rumor."),
    "duplicate": ("Repost", BLUE, "Same account, same text again. Skipped by the Bloom filter."),
    "verified_true": ("Verified true", GREEN, "Repeats a claim that fact-checkers checked and confirmed."),
    "unknown": ("No signal", "#8d8679", "No match, and a low rumor probability."),
}


# ------------------------------------------------------------------------------------------------- connections
@st.cache_resource
def database():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)["rumor_radar"]


@st.cache_resource
def producer():
    return Producer({"bootstrap.servers": KAFKA})


def utcnow():
    """Naive UTC time, the form pymongo returns."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


# ------------------------------------------------------------------------------------------------- runs
def runs():
    return list(database().runs.find().sort("number", -1))


def run_id():
    """The run chosen in the sidebar; None = the collections from before runs existed (posts, alerts, ...)."""
    return st.session_state.get("run")


def run_doc():
    return database().runs.find_one({"_id": run_id()}) or {}


def coll(name):
    return database()[f"{name}_{run_id()}" if run_id() else name]


def spark_live():
    """RunAll writes a heartbeat into its run every 0.5 s."""
    newest = next(iter(runs()), None)
    return bool(newest and newest["status"] == "running" and utcnow() - newest["heartbeat_at"] < timedelta(seconds=15))


def is_live():
    """Is the chosen run the one Spark is writing to right now?"""
    doc = run_doc()
    return bool(doc and doc["status"] == "running" and spark_live())


def new_run():
    """Ask RunAll for a new run and wait until its collections exist. Returns the new run id (None = no answer)."""
    before = next(iter(runs()), {}).get("_id")
    database().requests.replace_one({"_id": "new_run"}, {"_id": "new_run", "at": utcnow()}, upsert=True)
    for _ in range(60):
        time.sleep(0.5)
        newest = next(iter(runs()), {}).get("_id")
        if newest != before:
            send_control("restart")                          # the replayer starts again from the first tweet
            return newest
    database().requests.delete_one({"_id": "new_run"})
    return None


# ------------------------------------------------------------------------------------------------- settings + replayer
def setting(doc_id, field, default):
    return (database().settings.find_one({"_id": doc_id}) or {}).get(field, default)


def save_setting(doc_id, field, key):
    database().settings.update_one({"_id": doc_id}, {"$set": {field: st.session_state[key]}}, upsert=True)


def send_control(command):
    """The replayer reads every new line of this file (same commands as in its terminal)."""
    with open(CONTROL_FILE, "a", encoding="utf-8") as f:
        f.write(command + "\n")


@st.cache_resource
def _replayer():
    return {"process": None}


def start_replayer(rate):
    log = open(os.path.join(REPO, "producer", "replayer.log"), "w", encoding="utf-8")
    _replayer()["process"] = subprocess.Popen(
        [sys.executable, "-u", os.path.join(REPO, "producer", "replayer.py"), "--rate", str(rate)],
        stdin=subprocess.DEVNULL, stdout=log, stderr=log, cwd=REPO, env={**os.environ, "PYTHONIOENCODING": "utf-8"})


def stream_flowing():
    """True if the replayer runs: started from this page, or (started in a terminal) posts arrived in the last 8 s."""
    p = _replayer()["process"]
    if p is not None and p.poll() is None:
        return True
    newest = next(iter(runs()), None)
    if not newest:
        return False
    last = database()[f"q1_batches_{newest['_id']}"].find_one({"posts": {"$gte": 10}}, sort=[("at", -1)])
    return bool(last and utcnow() - last["at"] < timedelta(seconds=8))


# ------------------------------------------------------------------------------------------------- what the pages read
def batches(limit=60):
    """Newest Q1 micro-batches, oldest first (index: at)."""
    return list(coll("q1_batches").find().sort("at", -1).limit(limit))[::-1]


def totals():
    """Counters of the run, summed over its micro-batch documents: much cheaper than counting every post."""
    row = next(coll("q1_batches").aggregate([{"$group": {
        "_id": None, "posts": {"$sum": "$posts"}, "known_rumor": {"$sum": "$known_rumor"},
        "likely_rumor": {"$sum": "$likely_rumor"}, "duplicate": {"$sum": "$duplicates"},
        "verified_true": {"$sum": "$verified_true"}, "batches": {"$sum": 1}}}]), None)
    row = row or {"posts": 0, "known_rumor": 0, "likely_rumor": 0, "duplicate": 0, "verified_true": 0, "batches": 0}
    row["unknown"] = row["posts"] - sum(row[s] for s in ("known_rumor", "likely_rumor", "duplicate", "verified_true"))
    return row


@st.cache_data
def claim(claim_id):
    return database().claims.find_one({"_id": claim_id}) or {}


def spreading(limit=12):
    """Claims inside the 10-minute windows that are still open: for each claim, its window with most accounts."""
    newest = coll("claim_windows").find_one(sort=[("window_start", -1)])
    if not newest:
        return []
    open_since = newest["window_start"] - timedelta(minutes=9)
    return list(coll("claim_windows").aggregate([
        {"$match": {"window_start": {"$gte": open_since}}},                     # index (window_start, accounts)
        {"$sort": {"accounts": -1}},
        {"$group": {"_id": "$claim_id", "accounts": {"$first": "$accounts"}, "posts": {"$first": "$posts"},
                    "window_start": {"$first": "$window_start"}}},
        {"$sort": {"accounts": -1, "_id": 1}}, {"$limit": limit}]))


def publish(text, author):
    """Send one post to Kafka `posts`, exactly like the replayer does. Returns the message."""
    now = datetime.now(timezone.utc)
    msg = {"post_id": f"dash-{uuid.uuid4().hex[:12]}", "author_id": author, "text": text,
           "event_time": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", "type": "post", "orig_post_id": None,
           "sent_at_ms": int(now.timestamp() * 1000), "truth": None}
    producer().produce("posts", key=author, value=json.dumps(msg, ensure_ascii=False).encode("utf-8"))
    producer().flush(5)
    return msg


def last_message(topic):
    """The newest message of a Kafka topic, read directly from Kafka: {partition, offset, key, value} or None."""
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "dashboard-peek", "enable.auto.commit": False})
    try:
        meta = consumer.list_topics(topic, timeout=4).topics[topic]
        newest = None
        for p in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=4)
            if high > low:
                consumer.assign([TopicPartition(topic, p, high - 1)])
                m = consumer.poll(4)
                if m and not m.error() and (newest is None or m.timestamp()[1] > newest.timestamp()[1]):
                    newest = m
        if newest is None:
            return None
        return {"partition": newest.partition(), "offset": newest.offset(), "partitions": len(meta.partitions),
                "key": (newest.key() or b"").decode("utf-8"), "value": json.loads(newest.value())}
    finally:
        consumer.close()


def csv(name):
    """A result file of the evaluation jobs, or None if the job was not run yet."""
    path = os.path.join(RESULTS, name)
    return pd.read_csv(path, comment="#") if os.path.exists(path) else None


# ------------------------------------------------------------------------------------------------- small HTML pieces
@st.cache_resource
def _desk_css():
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "ui", "desk.css"), encoding="utf-8") as f:
        return f"<style>{f.read()}</style>"


def desk_css():
    """The shared stylesheet of the desk: masthead, stat line, ranking, tape. Loaded once per page run."""
    st.html(_desk_css())


def esc(text):
    return html.escape(str(text or ""))


def arabic(text, size="1rem"):
    """Arabic text, right to left."""
    st.html(f'<div dir="rtl" lang="ar" style="font-size:{size};line-height:1.7">{esc(text)}</div>')


def no_data(what="Nothing in this run yet."):
    st.info(f"{what} Start Spark with `bash start.sh`, then press **Start the stream** in the sidebar.",
            icon=":material/sensors_off:")
