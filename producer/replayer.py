"""Rumor Radar replayer: replays Arabic tweets into Kafka as a live stream of posts.

Each message on topic `posts` (key = author_id) looks like:
  {"post_id": "...", "author_id": "acc_00042", "text": "...", "event_time": "2026-11-30T20:10:00.123Z",
   "type": "post" | "share" | "burst", "orig_post_id": null | "...",
   "sent_at_ms": 1764533400123,                       # wall clock when sent -> end-to-end latency
   "truth": {"dataset": "arcov19", "claim": "claim002", "label": "False"}}   # evaluation only

Runtime control (same commands from the terminal or from producer/control.txt, which the dashboard appends to):
  rate 500            change posts per second (50..2000 in the experiments)
  interval 2          send in ticks: every 2 s one batch of rate*2 posts (0 = continuous, one by one)
  burst [N] [CLAIM]   inject N reworded copies of a debunked AraFacts claim from N distinct accounts
  share 0.3           probability that a message is a share of a recent post
  late 0.1            fraction of posts whose event_time is in the past (tests the watermark)
  latemax 420         how late, at most, in seconds (default 240 = 4 min; > 300 = some posts behind Q2's 5-min watermark)
  restart             start again from the first tweet (the dashboard sends it when a new run opens)
  stats | quit

Run:  python producer/replayer.py --rate 100                 (continuous: one post every 10 ms)
      python producer/replayer.py --rate 100 --interval 2    (server-like ticks: 200 posts every 2 s)
"""
import argparse
import csv
import json
import os
import random
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone

from confluent_kafka import Producer

csv.field_size_limit(10_000_000)
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------- data loading
def first_existing(*paths):
    for p in paths:
        if os.path.exists(p):
            return p
    raise FileNotFoundError(f"none of these exist: {paths}")


def load_tweets(data_dir):
    """All ArCOV19-Rumors tweets: list of {text, claim, label}. Prefers data/raw, falls back to the sample."""
    tweets_dir = first_existing(os.path.join(data_dir, "raw", "arcov19_rumors", "relevant_tweets"),
                                os.path.join(data_dir, "samples", "arcov19_rumors", "relevant_tweets"))
    tweets = []
    for name in sorted(os.listdir(tweets_dir)):
        if not name.endswith(".txt"):
            continue
        # proper TSV parsing: tweet text can contain newlines inside "quotes"
        with open(os.path.join(tweets_dir, name), encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f, delimiter="\t"):
                text = (row.get("tweetText") or "").strip()
                if text:
                    tweets.append({"text": text, "claim": name[:-4], "label": row.get("label")})
    return tweets, tweets_dir


def load_debunked_claims(data_dir):
    """AraFacts claims labeled False: {ClaimID: claim text}. Bursts reword one of these."""
    path = first_existing(os.path.join(data_dir, "raw", "arafacts", "AraFacts.csv"),
                          os.path.join(data_dir, "samples", "arafacts", "AraFacts_sample.csv"))
    with open(path, encoding="utf-8", newline="") as f:
        return {r["ClaimID"]: r["claim"].strip() for r in csv.DictReader(f)
                if r.get("normalized_label") == "False" and r.get("claim", "").strip()}


# ---------------------------------------------------------------- rewording (for bursts)
PREFIXES = ["عاجل: ", "انتشر خبر أن ", "يقولون إن ", "منقول: ", "خبر مؤكد: ", "شاهد قبل الحذف! "]
SUFFIXES = [" انشروها", " #عاجل", " 😱😱", " ‼️", " والله العظيم", " شاركوا قبل ما ينحذف"]
LETTER_SWAPS = [("أ", "ا"), ("إ", "ا"), ("ة", "ه"), ("ى", "ي")]   # common spelling variants


def reword(text, rng):
    """A cheap paraphrase: add a prefix/suffix, drop or swap a word, change spelling of some letters.
    The result stays close to the original, which is what MinHash LSH has to catch."""
    words = text.split()
    if len(words) > 6 and rng.random() < 0.5:                 # drop one word
        del words[rng.randrange(len(words))]
    if len(words) > 3 and rng.random() < 0.5:                 # swap two neighbouring words
        i = rng.randrange(len(words) - 1)
        words[i], words[i + 1] = words[i + 1], words[i]
    out = " ".join(words)
    for a, b in LETTER_SWAPS:
        if rng.random() < 0.3:
            out = out.replace(a, b)
    if rng.random() < 0.6:
        out = rng.choice(PREFIXES) + out
    if rng.random() < 0.6:
        out = out + rng.choice(SUFFIXES)
    return out


# ---------------------------------------------------------------- the replayer
def iso_utc(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Replayer:
    def __init__(self, args):
        # A new seed every run: with a fixed seed a second run would send the SAME (account, text) pairs again,
        # and Q1's Bloom filter (which remembers all runs) would rightly call them reposts. Pass --seed for benchmarks.
        if args.seed is None:
            args.seed = random.SystemRandom().randrange(1, 10**9)
        print(f"seed {args.seed}")
        self.rng = random.Random(args.seed)
        self.topic = args.topic
        self.rate = args.rate
        self.share_prob = args.share_prob
        self.late_frac = args.late_frac
        self.late_max = args.late_max        # late posts are 60..late_max seconds old
        self.interval = args.interval        # 0 = continuous; N > 0 = send one batch every N seconds
        self.running = True
        self.lock = threading.Lock()

        self.tweets, src = load_tweets(args.data_dir)
        self.rng.shuffle(self.tweets)
        self.claims = load_debunked_claims(args.data_dir)
        print(f"loaded {len(self.tweets)} tweets from {src}, {len(self.claims)} debunked AraFacts claims")

        # Simulated accounts. A few accounts post a lot, most post rarely (Zipf-like, like real social media).
        self.accounts = [f"acc_{i:05d}" for i in range(args.accounts)]
        weights = [1.0 / (i + 1) ** 0.8 for i in range(args.accounts)]
        self.cum_weights = [sum(weights[:1])]
        for w in weights[1:]:
            self.cum_weights.append(self.cum_weights[-1] + w)

        self.recent = deque(maxlen=1000)     # recent original posts that can be shared
        self.burst_queue = deque()           # (send_at, message) waiting to go out
        self.run_id = format(int(time.time()), "x")   # makes post_id unique across runs
        self.seq = 0
        self.tweet_idx = 0
        self.counts = {"post": 0, "share": 0, "burst": 0, "delivered": 0, "errors": 0}

        self.producer = Producer({
            "bootstrap.servers": args.bootstrap,
            "linger.ms": 20,          # group messages for 20 ms into one batch -> higher throughput
            "acks": "1",
        })

    # -- helpers
    def pick_author(self):
        return self.rng.choices(self.accounts, cum_weights=self.cum_weights)[0]

    def next_id(self):
        self.seq += 1
        return f"{self.run_id}-{self.seq}"

    def event_time(self, now):
        if self.rng.random() < self.late_frac:            # late / out-of-order post
            return iso_utc(now - self.rng.uniform(60, max(60, self.late_max)))
        return iso_utc(now)

    def on_delivery(self, err, _msg):
        if err is None:
            self.counts["delivered"] += 1     # Kafka confirmed it stored the message
        else:
            self.counts["errors"] += 1

    def send(self, msg):
        msg["sent_at_ms"] = int(time.time() * 1000)
        value = json.dumps(msg, ensure_ascii=False).encode("utf-8")
        while True:
            try:
                self.producer.produce(self.topic, key=msg["author_id"].encode(), value=value,
                                      on_delivery=self.on_delivery)
                break
            except BufferError:              # local queue full: let it drain, then retry
                self.producer.poll(0.05)
        self.counts[msg["type"]] += 1

    # -- message builders
    def make_message(self, now):
        if self.recent and self.rng.random() < self.share_prob:
            orig = self.rng.choice(self.recent)
            return {"post_id": self.next_id(), "author_id": self.pick_author(), "text": orig["text"],
                    "event_time": self.event_time(now), "type": "share", "orig_post_id": orig["post_id"],
                    "truth": orig["truth"]}
        t = self.tweets[self.tweet_idx]
        self.tweet_idx = (self.tweet_idx + 1) % len(self.tweets)   # loop over the dataset forever
        msg = {"post_id": self.next_id(), "author_id": self.pick_author(), "text": t["text"],
               "event_time": self.event_time(now), "type": "post", "orig_post_id": None,
               "truth": {"dataset": "arcov19", "claim": t["claim"], "label": t["label"]}}
        self.recent.append(msg)
        return msg

    def schedule_burst(self, n=300, claim_id=None, seconds=30):
        """n reworded copies of one debunked claim, from n DIFFERENT accounts, spread over `seconds`."""
        if claim_id is None or claim_id not in self.claims:
            claim_id = self.rng.choice(sorted(self.claims))
        n = min(n, len(self.accounts))
        authors = self.rng.sample(self.accounts, n)
        now = time.time()
        for i, author in enumerate(authors):
            send_at = now + seconds * i / n
            self.burst_queue.append((send_at, {
                "post_id": self.next_id(), "author_id": author, "text": reword(self.claims[claim_id], self.rng),
                "event_time": None, "type": "burst", "orig_post_id": None,
                "truth": {"dataset": "arafacts", "claim": claim_id, "label": "False"}}))
        print(f"burst scheduled: {n} posts about {claim_id} over {seconds}s -> {self.claims[claim_id][:70]}...")

    # -- control commands (terminal + control file)
    def command(self, line):
        parts = line.strip().split()
        if not parts:
            return
        cmd, rest = parts[0].lower(), parts[1:]
        with self.lock:
            try:
                if cmd == "rate":
                    self.rate = max(1, int(rest[0])); print(f"rate -> {self.rate}/s")
                elif cmd == "burst":
                    n = int(rest[0]) if rest else 300
                    self.schedule_burst(n, rest[1] if len(rest) > 1 else None)
                elif cmd == "interval":
                    self.interval = max(0.0, float(rest[0])); print(f"interval -> {self.interval}s")
                elif cmd == "latemax":
                    self.late_max = float(rest[0]); print(f"late posts up to {self.late_max:.0f}s old")
                elif cmd == "share":
                    self.share_prob = float(rest[0]); print(f"share probability -> {self.share_prob}")
                elif cmd == "late":
                    self.late_frac = float(rest[0]); print(f"late fraction -> {self.late_frac}")
                elif cmd == "restart":
                    self.tweet_idx = 0; self.recent.clear(); self.burst_queue.clear(); print("restarted from the first tweet")
                elif cmd == "stats":
                    print(self.counts)
                elif cmd in ("quit", "exit"):
                    self.running = False
                else:
                    print(f"unknown command: {line.strip()}")
            except (IndexError, ValueError):
                print(f"bad command: {line.strip()}")

    def read_stdin(self):
        for line in sys.stdin:
            self.command(line)

    def watch_control_file(self, path):
        """The dashboard appends commands to this file; we read only the new lines."""
        pos = os.path.getsize(path) if os.path.exists(path) else 0
        while self.running:
            if os.path.exists(path) and os.path.getsize(path) > pos:
                with open(path, encoding="utf-8") as f:
                    f.seek(pos)
                    new = f.read()
                    pos = f.tell()
                for line in new.splitlines():
                    print(f"[control file] {line}")
                    self.command(line)
            time.sleep(0.5)

    # -- main loop
    def run(self, duration=None, control_file=None):
        threading.Thread(target=self.read_stdin, daemon=True).start()
        if control_file:
            threading.Thread(target=self.watch_control_file, args=(control_file,), daemon=True).start()

        start = time.time()
        window_start, window_sent = start, 0      # sent = rate * elapsed (re-based when the rate changes)
        last_rate, last_report, last_delivered = self.rate, start, 0
        mode = f"one batch every {self.interval}s" if self.interval > 0 else "continuous"
        print(f"sending to '{self.topic}' at {self.rate} posts/s, {mode}  (type 'rate N', 'interval N', 'burst', 'stats', 'quit')")

        while self.running and (duration is None or time.time() - start < duration):
            now = time.time()
            with self.lock:
                if self.rate != last_rate:                   # rate changed -> restart the schedule
                    window_start, window_sent, last_rate = now, 0, self.rate
                elapsed = now - window_start
                if self.interval > 0:                        # tick mode: only count whole intervals
                    elapsed = (elapsed // self.interval) * self.interval
                due = int(elapsed * self.rate) - window_sent
                for _ in range(max(0, due)):
                    self.send(self.make_message(now))
                window_sent += max(0, due)
                if self.interval > 0 and due > 0:
                    print(f"[server {time.strftime('%H:%M:%S')}] tick: sent {due} posts")
                while self.burst_queue and self.burst_queue[0][0] <= now:
                    _, msg = self.burst_queue.popleft()
                    msg["event_time"] = iso_utc(now)
                    self.send(msg)

            self.producer.poll(0)                            # run delivery callbacks
            if now - last_report >= 5:
                d = self.counts["delivered"]
                print(f"[{time.strftime('%H:%M:%S')}] delivered {(d - last_delivered) / (now - last_report):7.1f} msg/s"
                      f" | {self.counts}")
                last_report, last_delivered = now, d
            time.sleep(0.005)

        not_delivered = self.producer.flush(10)   # wait up to 10 s for messages still in the local queue
        print(f"stopped. queued: {self.counts} | not delivered: {not_delivered}")
        if not_delivered:
            print("WARNING: some messages never reached Kafka - is it running?  docker compose up -d")


def main():
    ap = argparse.ArgumentParser(description="Replay Arabic tweets into Kafka.")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="posts")
    ap.add_argument("--rate", type=int, default=100, help="posts per second")
    ap.add_argument("--interval", type=float, default=0, help="0 = continuous; N = send one batch every N seconds")
    ap.add_argument("--accounts", type=int, default=5000, help="number of simulated accounts")
    ap.add_argument("--share-prob", type=float, default=0.2)
    ap.add_argument("--late-frac", type=float, default=0.05)
    ap.add_argument("--late-max", type=float, default=240, help="max lateness of late posts, seconds")
    ap.add_argument("--duration", type=float, default=None, help="stop after N seconds (for benchmarks)")
    ap.add_argument("--seed", type=int, default=None, help="random seed (default: new every run)")
    ap.add_argument("--data-dir", default=os.path.join(REPO, "data"))
    ap.add_argument("--control-file", default=os.path.join(REPO, "producer", "control.txt"))
    args = ap.parse_args()
    Replayer(args).run(duration=args.duration, control_file=args.control_file)


if __name__ == "__main__":
    main()
