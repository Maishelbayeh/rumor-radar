# Rumor Radar

**Is this Arabic post repeating a rumor that fact-checkers already debunked? Does it look like a new rumor? Which rumors are spreading fastest right now?**

Rumor Radar is a streaming big-data system that answers these three questions for fact-checkers and newsroom editors.
Posts flow through **Kafka** into two **Spark Structured Streaming** queries (Scala), are stored in **MongoDB**, analysed
with **Spark SQL**, and shown in a **Streamlit** dashboard whose controls change what the running system does.

Course project — Big Data Analytics (489124), An-Najah National University, Dr. Hamed Abdelhaq. Author: Mai Shelbayeh.
Repository: <https://github.com/Maishelbayeh/rumor-radar>

---

<div dir="rtl">

## ملخص بالعربي

**المشكلة:** وقت الأزمات، في إشاعات بتضل تنتشر على السوشال ميديا العربي **حتى بعد** ما منصّات التحقق (مسبار، فتبيّنوا، AFP...) كذّبتها. وكثير مرات بتنتشر بصياغة جديدة.

**شو بيعمل السيستم مع كل post بيوصل:**

1. **Kafka** بيستقبل الـ post. الـ replayer بيبعث tweets حقيقية من ArCOV19 كأنها stream مباشر.
2. **Spark Q1** بياخد الـ posts كل ثانيتين، وبيعمل لكل واحد:
   - بينظّف النص العربي. مثلاً `أعلنت الصحّة` بتصير `اعلنت الصحه`.
   - **Bloom filter:** إذا نفس الحساب نشر نفس النص قبل، بيسجّله `duplicate` وبيتخطّاه.
   - **MinHash LSH:** بيدوّر على أقرب إشاعة مكذّبة من بين `6,222` إشاعة، **من غير** ما يقارن مع كلهم.
   - إذا التشابه `≥ 0.5`، القرار **`known_rumor`**، مع رابط التكذيب.
   - إذا ما في تشابه، **موديل logistic regression** بيعطي احتمال إنه إشاعة جديدة. إذا `≥ 0.7`، القرار **`likely_rumor`** وبيروح لمراجعة إنسان.
   - إذا الـ post بيطابق خبر أكّدته منصّات التحقق (`True`)، القرار `verified_true`، مش إشاعة.
   - غير هيك، القرار `unknown`.
3. **Spark Q2** بيعدّ لكل إشاعة: كم حساب **مختلف** نشرها بآخر `10` دقايق (بالـ **HyperLogLog**). إذا العدد عدّى الحد، بيطلع **alert**.
4. كل إشي بينحفظ بـ **MongoDB**، و **Spark SQL** بيحلل الداتا المخزّنة.
5. **الـ dashboard** بيعرض النتائج. وفيه controls بتغيّر سلوك السيستم وهو شغّال: thresholds، سرعة الـ replayer، موجة إشاعة، و `New run` (collections جديدة والـ stream من الأول).

**أهم الأرقام:**
- الـ LSH بيلاقي `97.5%` من المطابقات، وبيقارن `2,139` زوج بدل `63` مليون.
- الـ HyperLogLog خطأه `~1%` بـ `3.3 KB` بدل `97.5 MB`.
- الـ Bloom filter خطأه `1.0%` بـ `1.2 MB` بدل `60 MB`.
- القرار بيوصل خلال `~1.3` ثانية من لحظة النشر، حتى على `1,000` post بالثانية.

القسم 3 تحت ("The life of one post") بيمشي مع post واحد حقيقي من أول خطوة لآخر خطوة.

</div>

---

## Contents
1. [What the system answers](#1-what-the-system-answers)
2. [Architecture](#2-architecture)
3. [The life of one post — step by step](#3-the-life-of-one-post--step-by-step)
4. [MongoDB schema and indexes](#4-mongodb-schema-and-indexes)
5. [Probabilistic data structures: parameters and results](#5-probabilistic-data-structures-parameters-and-results)
6. [The rumor model](#6-the-rumor-model)
7. [Performance](#7-performance)
8. [How to run](#8-how-to-run)
9. [Reproduce the numbers and figures](#9-reproduce-the-numbers-and-figures)
10. [Repository layout](#10-repository-layout)
11. [Data](#11-data)
12. [Known limitations](#12-known-limitations)
13. [Credits and AI use](#13-credits-and-ai-use)

---

## 1. What the system answers

| Question | Technique | Where | Output |
|---|---|---|---|
| Does this post repeat a claim that was already debunked? | **MinHash LSH** against 6,222 AraFacts claims + exact Jaccard on the candidates | Q1 | `status = known_rumor`, the claim, its debunk link, the similarity |
| If not, does it look like a new rumor? | **Logistic regression** (Spark MLlib), trained offline | Q1 | `rumor_prob`, `status = likely_rumor` if high |
| Which claims are spreading fastest now? | **Windowed stateful aggregation** with **HyperLogLog** distinct accounts | Q2 | `claim_windows`, `alerts` |
| Is this the same account posting the same text again? | **Bloom filter** | Q1 | `status = duplicate`, skipped |

Users: fact-checkers (what to check first) and newsroom editors (what is going viral).

## 2. Architecture

```
  ArCOV19 tweets (9,414)            AraFacts claims (6,222)              ArCOV19 labeled tweets
          │                                   │                                    │
          ▼                                   ▼  BuildClaimIndex (batch, once)     ▼  TrainRumorModel (batch, once)
 ┌─────────────────────┐            models/minhash_lsh + claim index        models/rumor_lr
 │ producer/replayer.py│            + MongoDB `claims`                              │
 │ 50..2000 posts/s    │◄── producer/control.txt (rate, burst) ◄── dashboard        │
 └─────────┬───────────┘                                                            │
           │ JSON, key = author_id                                                  │
           ▼                                                                        │
 ┌─────────────────────────────┐                                                    │
 │ Kafka topic `posts`         │ 6 partitions                                       │
 └─────────┬───────────────────┘                                                    │
           ▼                                                                        │
 ┌────────────────────────────────────────────────────────────┐                     │
 │ Q1Ingest  (Structured Streaming, micro-batch every 2 s)    │◄────────────────────┘
 │ parse JSON → normalize Arabic → Bloom filter (reposts)     │◄── MongoDB `settings`
 │ → MinHash LSH match → rumor model → status                 │    (min_similarity, likely_rumor)
 └───────┬─────────────────────────────────┬──────────────────┘
         │ every post                      │ known_rumor posts only, key = claim_id
         ▼                                 ▼
 MongoDB `posts`             ┌─────────────────────────────┐
 MongoDB `q1_batches`        │ Kafka topic `matched`       │ 3 partitions
         │                   └─────────┬───────────────────┘
         │                             ▼
         │                   ┌──────────────────────────────────────────────┐
         │                   │ Q2Windows (STATEFUL, every 5 s)              │◄── MongoDB `settings`
         │                   │ window 10 min / slide 1 min, watermark 5 min │    (alert_accounts)
         │                   │ count(*) + approx_count_distinct (HLL)       │
         │                   └──────┬──────────────────────┬────────────────┘
         │                          ▼                      ▼
         │              MongoDB `claim_windows`    Kafka `alerts` + MongoDB `alerts`
         ▼                          │                      │
 BatchAnalytics (Spark SQL, reads MongoDB) ──► MongoDB `insights`
         │                          │                      │
         └──────────────────────────┴──────────┬───────────┘
                                               ▼
                              dashboard/app.py (Streamlit, reads MongoDB)
```

Kafka topics:

| Topic | Partitions | Key | Why this key |
|---|---|---|---|
| `posts` | 6 | `author_id` | All posts of one account land in one partition, so they stay in order. There are thousands of accounts, so the load spreads over the 6 partitions. |
| `matched` | 3 | `claim_id` | All matches of one claim land in one partition: Q2 aggregates per claim. |
| `alerts` | 1 | `claim_id` | Few messages; any other service can subscribe. |

## 3. The life of one post — step by step

We follow one real post from this repository's test run. A visitor typed a reworded version of a debunked claim in
the dashboard:

```
عاجل: تُعلن الحرب النووية على أميركا وتتوعد بمسح واشنطن عن وجه الأرض، وتتهمها رسمياً بالوقوف وراء انتشار فايروس كورونا. انشروها
```

### Step 0 — prepared once, before the stream (batch jobs)

* **`BuildClaimIndex`** reads the 6,222 AraFacts claims, normalizes them (step 4), turns each into a set of words,
  computes 80 MinHash values per claim and groups them into 20 bands of 4 (step 6). It saves the index in `models/`
  and writes every claim (text, label, fact-checking site, debunk URL) into MongoDB `claims`.
* **`TrainRumorModel`** trains the logistic-regression model on labeled ArCOV19 tweets and saves it in
  `models/rumor_lr` (section 6).

### Step 1 — a post is created (`producer/replayer.py`, or the dashboard)

The replayer turns the ArCOV19 tweets into a live stream: it sends them to Kafka at a chosen rate (50–2,000 posts/s,
changeable while it runs). ArCOV19 has no account ids, so it simulates 5,000 accounts where a few accounts post a lot
and most post rarely (Zipf-like, as on real social media). It also sends:

* **shares** (20 %): another account re-posts a recent post (`type = share`) — this is what "spreading" means;
* **late posts** (5 %): `event_time` 1–4 minutes in the past, to test the watermark;
* **bursts** on demand: N reworded copies of one debunked claim from N different accounts within 30 s
  (prefix like `عاجل:`, drop or swap a word, a suffix like `انشروها`).

Every message is JSON with an event timestamp:

```json
{"post_id": "dash-3f0c9a1b2d4e", "author_id": "visitor_a", "text": "عاجل: تُعلن الحرب النووية ...",
 "event_time": "2026-12-13T21:58:10.120Z", "type": "post", "orig_post_id": null,
 "sent_at_ms": 1797285490120, "truth": null}
```

`sent_at_ms` is used to measure end-to-end latency. `truth` holds the dataset label for evaluation only;
**the pipeline never reads it**.

### Step 2 — Kafka topic `posts`

The message is published with key `author_id`, so Kafka puts it in partition `hash(author_id) mod 6`
(this post went to partition 4). Kafka keeps the messages even if Spark is stopped; Spark continues from the
last offset it saved.

### Step 3 — Q1 reads a micro-batch (`Q1Ingest.scala`)

Structured Streaming checks Kafka every **2 seconds** (the trigger) and takes all new messages as one micro-batch.
Inside `foreachBatch`, the micro-batch is a normal DataFrame, so we can cache it, count it, and write it with the
batch MongoDB writer. The Kafka offsets are saved in `checkpoints/q1-mongo/`, so a restart continues where it stopped.

### Step 4 — parse JSON and normalize the Arabic text (`Common.scala`, `ArabicText.scala`)

`from_json` turns the bytes into columns. `ArabicText.normalize` makes different spellings of the same word equal,
using only built-in Spark functions, in this order:

| Rule | Example |
|---|---|
| Unicode NFKC (presentation forms → normal letters) | `ﺳﻴﺪﺓ` → `سيدة` |
| Arabic-Indic digits → 0–9 | `١٠٠` → `100` |
| remove links and @mentions | `https://t.co/x` → ` ` |
| remove tashkeel and tatweel | `الصّحّة` → `الصحة`, `كـــورونا` → `كورونا` |
| `أ إ آ ٱ` → `ا`, `ة` → `ه`, `ى` → `ي`, `ؤ` → `و`, `ئ` → `ي` | `أميركا` → `اميركا` |
| drop emoji, `#`, punctuation | `#كورونا` → `كورونا` |
| repeated letters | `كوروووونا` → `كورونا` |

Our post becomes:

```
عاجل تعلن الحرب النوويه علي اميركا وتتوعد بمسح واشنطن عن وجه الارض وتتهمها رسميا بالوقوف وراء انتشار فايروس كورونا انشروها
```

The **same** function is applied to the claims in step 0, so a post and a claim are compared on equal terms.

### Step 5 — Bloom filter: is this a repost? (`RepostFilter.scala`)

*Problem:* the same account posting the same text again adds no information, but would go through the expensive
steps again and be counted again as spread. Remembering every (account, text) pair exactly grows without limit.

*Solution:* a Bloom filter of fixed size answers "seen before?". The key is `xxhash64(author_id, text_norm)`.

*Parameters from the accepted error* (n = 1,000,000 posts, false-positive rate p = 1 %):

```
m = −n · ln p / (ln 2)²  = 1,000,000 · 4.605 / 0.4805 = 9,585,059 bits ≈ 1.2 MB
k = (m / n) · ln 2       = 9.585 · 0.693 = 6.64  →  7 hash functions
```

Spark's `BloomFilter.create(n, p)` uses the same formulas (Q1 prints `m = 9585088 bits, k = 7`).
A Bloom filter has **no false negatives**: a real repost is always caught. A false positive (a new post called a
repost) happens with probability 1 %.

*Important:* a **share by another account** has a different `author_id`, so it is **never** dropped — Q2 counts
exactly those as spread. In the test run, the same text sent by `visitor_a` twice → the second copy became
`duplicate`; the same text from `visitor_b` → processed normally.

A repost is still written to MongoDB (with `status = duplicate`) but skips steps 6–7 and is not sent to Q2.
The filter is saved after every micro-batch (`checkpoints/q1-mongo-bloom.bin` and a previous copy), so a restart
keeps it, and a batch that Spark re-runs after a crash is not called a repost of itself.

### Step 6 — MinHash LSH: closest debunked claim (`ClaimMatcher.scala`)

*Problem:* comparing each post with all 6,222 claims is 6,222 comparisons per post — 6.2 million per second at
1,000 posts/s.

**6a. Text → set of words.** Distinct words of the normalized text, without very common words (`في، من، علي، عن ...`)
and 1-letter words:

```
post  (18 words): عاجل تعلن الحرب النوويه اميركا وتتوعد بمسح واشنطن وجه الارض وتتهمها رسميا بالوقوف وراء انتشار فايروس كورونا انشروها
claim (17 words): الصين تعلن الحرب النوويه اميركا وتتوعد بمسح واشنطن وجه الارض وتتهمها رسميا بالوقوف وراء انتشار فايروس كورونا
```

**6b. Set → 80 MinHash values.** Each of 80 random hash functions gives the minimum hash over the words of the set
(Spark ML `MinHashLSH`). For two sets, the chance that one MinHash value is equal equals their Jaccard similarity.

**6c. 80 values → 20 bands of 4 (b = 20, r = 4).** Each band (4 values) becomes one key. A post becomes a
**candidate** for a claim if **at least one band is identical** (all 4 values equal):

```
P(candidate) = 1 − (1 − J⁴)²⁰          threshold ≈ (1/b)^(1/r) = (1/20)^(1/4) ≈ 0.47
J = 0.3 → 15 %      J = 0.47 → 63 %      J = 0.5 → 73 %      J = 0.7 → 99.6 %      J = 0.84 → ≈ 100 %
```

Spark's `MinHashLSH` only supports r = 1 (a match in any single hash), so we use it to compute the 80 hashes and
do the 20 × 4 banding ourselves. The band → claims lookup table (122,789 buckets) and the claims' word sets are
**broadcast** once to every executor, so each post is matched locally, without a join or shuffle.

**6d. Exact Jaccard on the candidates only**, keep the best:

```
J = |post ∩ claim| / |post ∪ claim| = 16 / (18 + 17 − 16) = 16 / 19 = 0.8421
```

The post's closest claim is **`MIS_166`** (label False, debunked by **Misbar**), similarity **0.84**.
On average a post has **0.2 candidates** instead of 6,222 comparisons (section 5).

### Step 7 — rumor model for posts with no match (`RumorModel.scala`)

LSH only knows claims that are already in AraFacts. For a post with no match (similarity < 0.5), a logistic
regression gives `rumor_prob`, how much the post *looks like* a rumor:

```
features x = [ TF-IDF of the words (65,536 hashed),  urgency words (عاجل، انشروا، حصري ...),  has a link,  number of "!" ]
rumor_prob = 1 / (1 + e^−(w·x + b))
```

The weights are broadcast once (65,536 IDF values + coefficients) and the sigmoid is computed in a UDF — the
same numbers as `PipelineModel.transform` (max difference 0.000000), but ~4× faster in the stream.
Example: `عاجل انشروا قبل الحذف شرب الماء الساخن مع الليمون ...` → `rumor_prob = 0.55`.

### Step 8 — the decision

| status | rule | meaning |
|---|---|---|
| `known_rumor` | LSH similarity ≥ `min_similarity` (default 0.5) | repeats a claim fact-checkers already debunked → show the debunk |
| `likely_rumor` | no match and `rumor_prob` ≥ `likely_rumor` (default 0.7) | may be a **new** rumor → send to a human fact-checker |
| `verified_true` | similarity ≥ `min_similarity`, but fact-checkers **confirmed** the claim (label `True`, 198 of 6,222) | not a rumor → show the fact-check, do not count it as spread |
| `unknown` | otherwise | no signal |
| `duplicate` | Bloom filter (step 5) | same account, same text again → skipped |

Both thresholds are read from MongoDB `settings` **at every micro-batch**: moving a dashboard slider changes the
next decisions without restarting anything. Our post: **`known_rumor`**.

### Step 9 — write the results

* **MongoDB `posts`** (MongoDB Spark Connector, `_id = post_id`, so a re-run batch replaces instead of duplicating):

```json
{ "_id": "dash-3f0c9a1b2d4e", "author_id": "visitor_a", "type": "post", "text": "...", "text_norm": "...",
  "event_time": "...", "status": "known_rumor", "rumor_prob": null,
  "match": { "claim_id": "MIS_166", "similarity": 0.8421, "claim_label": "False" },
  "kafka_partition": 4, "processed_at": "...", "latency_ms": 877 }
```

* **Kafka `matched`** — only `known_rumor` posts (they have a claim): `{post_id, claim_id, author_id, event_time,
  similarity, sent_at_ms}`, key `claim_id`. Q2 reads this, so the LSH matching runs only once.
* **MongoDB `q1_batches`** — one metrics document per micro-batch (posts, duplicates, decisions, duration, latency).

This post took **0.9 s** from Kafka to MongoDB (`latency_ms = 877`), and the dashboard showed the result **1.2 s**
after the visitor clicked *Check*.

### Step 10 — Q2: how fast is each claim spreading? (`Q2Windows.scala`, the stateful query)

Q2 reads Kafka `matched` and counts, **per claim**, in **sliding windows on event time**:

| Setting | Value | Why it fits the data |
|---|---|---|
| window | 10 minutes | a burst of a recycled rumor lasts minutes |
| slide | 1 minute | an editor gets a fresh number every minute |
| watermark | 5 minutes on `event_time` | replayed posts arrive up to 4 min late; older than 5 min = dropped, so Spark can delete old windows from its state (bounded memory) |
| aggregation | `count(*)` and `approx_count_distinct(author_id, 0.02)` | posts, and **distinct accounts** (HyperLogLog++) — 200 posts from 1 account is not spread, 200 accounts is |
| output mode | `update` | the dashboard needs the **current** count of a window that is still open |
| sink | `foreachBatch` → MongoDB `claim_windows` (upsert, `_id = claim_id\|window_start`) | the connector has no streaming upsert of aggregates; in foreachBatch each window becomes one document that is replaced as it grows |
| trigger | 5 seconds | |

**HyperLogLog parameters.** Target relative standard deviation 2 %:

```
1.04 / √m = 0.02  →  m = 2,704 registers   (proposal)
Spark rounds up to a power of 2:  p = ⌈2 · log₂(1.106 / 0.02)⌉ = ⌈11.58⌉ = 12  →  m = 2¹² = 4,096
real standard error = 1.04 / √4096 = 1.6 %;  memory = 4,096 six-bit registers ≈ 3.3 KB per (claim, window)
```

### Step 11 — alerts

When a window has `accounts ≥ alert_accounts` (dashboard slider, read from MongoDB `settings` every batch), Q2 writes
an alert to **Kafka `alerts`** and **MongoDB `alerts`**. One burst is inside 10 overlapping windows (10-min window,
1-min slide), so a claim alerts again only if its new alert window starts ≥ 10 minutes after its last alert.
In the test run, a burst of 200 reworded copies of `AFP_376` raised one alert.

### Step 12 — batch analytics over the stored data (`BatchAnalytics.scala`)

A batch job reads MongoDB with the Spark Connector, registers `posts`, `claims`, `claim_windows`, `q1_batches` as
SQL views and answers with **Spark SQL** (joins, aggregations, window functions):

| Insight | SQL |
|---|---|
| `top_claims` — most recycled debunked claims | `posts JOIN claims`, `GROUP BY claim`, `COUNT(DISTINCT author_id)` |
| `by_source` — whose debunks come back most | `posts JOIN claims GROUP BY source` |
| `status_by_type` — how Q1 decided | `GROUP BY status, type` + `SUM(COUNT(*)) OVER ()` |
| `peak_windows` — busiest window of each claim | `ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY accounts DESC)` |
| `hll_check` — Q2's HyperLogLog vs exact | exact `COUNT(DISTINCT)` per sliding window from stored posts, `JOIN claim_windows` |
| `throughput` — micro-batch statistics | `PERCENTILE_APPROX` over `q1_batches` |

Results go to MongoDB `insights` (one document per question), which the dashboard shows.

### Step 13 — the dashboard (`dashboard/app.py`)

Every page, control and number explained, in Arabic: [`dashboard/README.md`](dashboard/README.md).

| Page | What the visitor does / sees |
|---|---|
| **Live** | a radar of the spreading claims (closer to the centre = more accounts, red circle = alert level), the ranking with fact-check links, posts as they arrive; a click on a dot opens the claim's spread curve and its wordings |
| **Follow a post** | pastes a text → the dashboard **publishes it to Kafka `posts`** and polls MongoDB by `_id` → every step with its real values: event, partition, cleaned text, Bloom filter, shared words, weight of each word in the model, stored document |
| **Architecture** | the data flow with live numbers; click a box for what it does and why; the event at every stage, read from Kafka and MongoDB |
| **Insights** | findings from the stored posts, a similarity what-if, the review queue, Spark SQL on demand, runs side by side |
| **Machine learning** | what the model adds over LSH alone, what it costs, precision / recall per threshold, strongest words |
| **Approx vs exact** | LSH S-curve, HyperLogLog error/memory per `rsd`, Bloom filter per `p` |

The radar and the architecture diagram are small custom components (`dashboard/ui/*.js`); the rest is plain Streamlit.

**Runs.** Every start of `RunAll`, and every click on **New run**, opens a new run `rN`: new MongoDB collections (`posts_rN`,
`claim_windows_rN`, `alerts_rN`, ...), a new checkpoint folder (empty windows, empty Bloom filter), and the replayer starts again
from the first tweet. *New run* does not restart Spark: the dashboard writes a request to MongoDB `requests`, `RunAll` stops both
queries and starts them on the new collections; the index and the model stay in memory. Old runs stay readable in the dashboard.
*Run Spark SQL now* works the same way: the batch queries run next to the stream, in their own FAIR scheduler pool.

Controls that **change what the system does** (sidebar):

| Control | Written to | Read by | Effect |
|---|---|---|---|
| Similarity threshold | `settings.pipeline.min_similarity` | Q1, every batch | which posts are `known_rumor` |
| Likely-rumor threshold | `settings.pipeline.likely_rumor` | Q1, every batch | which unmatched posts go to human review |
| Alert threshold | `settings.alerts.alert_accounts` | Q2, every batch | which windows raise alerts |
| Posts per second | `producer/control.txt` | replayer | input rate |
| Launch a rumor wave | `producer/control.txt` | replayer | N reworded copies of a claim from N accounts |
| New run | `requests` | `RunAll` | new collections, empty state, stream from the start |
| Run Spark SQL now | `requests` | `RunAll` | recomputes `insights_rN` |

## 4. MongoDB schema and indexes

Database `rumor_radar` (created by `infra/mongo-init.js`). The stream collections below exist once per run, with the suffix `_rN`:

| Collection | One document per | Key fields |
|---|---|---|
| `claims` | known claim (AraFacts) | `_id = claim_id`, `claim`, `label`, `source`, `source_url` |
| `posts` | post | `_id = post_id`, `status`, `match {claim_id, similarity, claim_label}` (embedded), `rumor_prob`, `text_norm`, `latency_ms` |
| `claim_windows` | (claim, 10-min window) | `_id = claim_id\|window_start`, `posts`, `accounts`, `alert` |
| `alerts` | alert | `claim_id`, `window_start`, `accounts`, `alerted_at` |
| `q1_batches`, `q2_batches` | micro-batch | `posts`, `duration_ms`, `latency_p50_ms`, ... |
| `insights` | Spark SQL question | `rows [...]`, `computed_at` |
| `runs` | live run | `number`, `started_at`, `ended_at`, `status`, `heartbeat_at` |
| `model_words` | word the model knows | `weight` (IDF × coefficient), `tweets` |
| `settings` | group of thresholds | `min_similarity`, `likely_rumor`, `alert_accounts` |

**Embedded vs referenced.** The match result (`claim_id`, `similarity`, `claim_label`) is **embedded** in each post:
it belongs to that post only, and the dashboard needs it together with the post. The claim itself (text, debunk
link) is **referenced** by `claim_id`: 6,222 claims are shared by many posts, so copying the text into every post
would waste space and could go out of date.

**Indexes and the queries that use them:**

| Index | Used by |
|---|---|
| `claim_windows {claim_id: 1, window_start: 1}` (unique) | spread curve of one claim (Live spread tab) |
| `claim_windows {window_start: -1, accounts: -1}` | "spreading now": newest windows, most accounts first |
| `posts _id` (default) | *Check a post* polls for one post |
| `posts {processed_at: -1}` | latest decisions, status counts of the last 2 minutes |
| `alerts {alerted_at: -1}`, `q1_batches {at: -1}`, `q2_batches {at: -1}` | newest alerts / batches |

## 5. Probabilistic data structures: parameters and results

All numbers: `bash spark/submit.sh rumorradar.EvaluateSketches` → `evaluation/results/*.csv`, figures by
`evaluation/plot_figures.py`.

### MinHash LSH vs exact Jaccard (all pairs)

10,146 posts (9,146 ArCOV19 tweets + 1,000 reworded AraFacts claims) × 6,222 claims.

| | exact (every pair) | LSH (b = 20, r = 4) |
|---|---|---|
| pairs compared | 63,128,412 | **2,139** (29,513× fewer) |
| time (16 cores) | 5.8 s | **1.3 s** |
| memory | claim sets 6.6 MB | + band lookup 20.9 MB |
| recall of matches (J ≥ 0.5) | 1.000 (by definition) | **0.975** (1,171 / 1,201) |
| precision | 1.000 | **1.000** (the candidates' Jaccard is computed exactly) |

Reworded claims matched back to the claim they were made from: **98.5 %**. Real tweets: recall 0.897 (182 / 203).
The measured P(candidate) per Jaccard bin follows the theoretical S-curve (`evaluation/results/fig_lsh_scurve.png`).

### HyperLogLog vs countDistinct

| distinct accounts | rsd | registers m | error | expected ± | exact memory | HLL memory | exact time | HLL time |
|---|---|---|---|---|---|---|---|---|
| 10,000 | 0.02 | 4,096 | +1.46 % | 1.63 % | 0.55 MB | 3.3 KB | 590 ms | 358 ms |
| 100,000 | 0.02 | 4,096 | +0.57 % | 1.63 % | 9.75 MB | 3.3 KB | 586 ms | 314 ms |
| 1,000,000 | 0.02 | 4,096 | +1.19 % | 1.63 % | 97.5 MB | 3.3 KB | 1,588 ms | 391 ms |
| 1,000,000 | 0.01 | 16,384 | −0.72 % | 0.81 % | 97.5 MB | 13.1 KB | 1,213 ms | 1,363 ms |
| 1,000,000 | 0.05 | 512 | +0.34 % | 4.60 % | 97.5 MB | 0.4 KB | 1,689 ms | 206 ms |

**In the real stream** (`hll_check`, clean run): Q2's HyperLogLog vs exact `COUNT(DISTINCT)` recomputed from the
stored posts, 138 windows with ≥ 20 accounts: mean |error| **0.93 %**, max **4.76 %**.

### Bloom filter vs an exact set (n = 1,000,000)

| target p | m (bits) | k | measured false positives | false negatives | Bloom memory | exact HashSet |
|---|---|---|---|---|---|---|
| 0.1 % | 14,377,588 | 10 | 0.103 % | 0 | 1.80 MB | 60.1 MB |
| **1 %** (used) | **9,585,059** | **7** | **1.004 %** | **0** | **1.20 MB** | 60.1 MB |
| 5 % | 6,235,225 | 4 | 5.005 % | 0 | 0.78 MB | 60.1 MB |

## 6. The rumor model

`TrainRumorModel` (Spark MLlib, batch):

* **Data:** the 9,414 ArCOV19 tweets. `rumor = 1` if the tweet's label is `False` (it spreads a false claim, 1,753);
  `0` for `True` or `Other` (states a true claim, denies the rumor, or only talks about it, 7,661).
* **Split by claim, not by tweet:** 100 claims for training, 38 for testing (seed 2026). All tweets of a claim are on
  the same side, so the test measures rumors the model has **never seen** — exactly its job in Q1. (Splitting by tweet
  would put rewordings of the same rumor on both sides and overstate the result.)
* **Features:** TF-IDF of the words (HashingTF 2¹⁶), urgency words, has-link, number of `!`.
* **Class weight 5.62** for rumors (~15 % of the training tweets), so the model does not learn to always say "no".
* **Results on the 38 unseen claims (1,160 tweets, 506 rumors):** ROC AUC **0.713**;
  at threshold 0.7: precision **0.771**, recall **0.287**; at 0.5: precision 0.749, recall 0.419.
  0.7 is the default because `likely_rumor` goes to a human: few false alarms matter more than catching all.
* **Is the model worth it?** (`EvaluateModel`, the same 1,160 unseen tweets, 506 of them spread a rumor)

  | method | flagged | right | precision | recall |
  |---|---|---|---|---|
  | rule: contains an urgency word | 134 | 102 | 0.761 | 0.202 |
  | LSH only | 18 | 18 | 1.000 | 0.036 |
  | model only (p ≥ 0.7) | 188 | 145 | 0.771 | 0.287 |
  | **LSH + model (what Q1 does)** | 205 | **162** | **0.790** | **0.320** |

* **Is the model needed at all?** (`EvaluateModel part=worth`, `ml_need.csv`) Of the **1,753** ArCOV19 tweets
  labelled False, **1,614 (92 %)** have **no** LSH match (best similarity < 0.5): without the model the system says
  nothing about them. 488 of those are on the 38 test claims; the model flags **144** at p ≥ 0.7 and **197** at
  p ≥ 0.5; the keyword rule flags 102. (On the 100 training claims the model flags 1,124 of 1,126, but it has seen
  those tweets, so that number is not a result.)
* **Baselines on the same 38 test claims** (seed 2026, 1,160 tweets, 506 rumors, `ml_baselines.csv`). The random
  score is uniform in [0, 1]; the keyword score is the number of urgency words (عاجل، انشروا، حصري، تحذير ...;
  the rule flags a tweet with at least one).

  | method | ROC AUC | flags a tweet when | flagged | precision | recall |
  |---|---|---|---|---|---|
  | random | 0.487 | u ≥ 0.5 | 582 | 0.431 | 0.496 |
  | random | 0.487 | u ≥ 0.7 | 365 | 0.419 | 0.302 |
  | keyword rule | 0.577 | ≥ 1 urgency word | 134 | 0.761 | 0.202 |
  | **LR model** | **0.713** | p ≥ 0.5 | 283 | 0.749 | 0.419 |
  | **LR model** | **0.713** | p ≥ 0.7 (Q1 default) | 188 | 0.771 | 0.287 |
  | LR model | 0.713 | its top 134 (as many as the rule) | 134 | 0.821 | 0.217 |

  The model's AUC is 0.136 higher than the rule's. Bootstrap over the 38 claims (1,000 rounds): 95 % CI of the
  difference **0.005 to 0.280**, model better in 98 % of rounds. So the model ranks better than the rule, but with
  only 38 test claims the size of the gain is uncertain. When both flag the same number of tweets, the gain is small
  (precision 0.82 vs 0.76). Most of the gain is **recall**: at about the rule's precision, the model finds 145
  rumors instead of 102 (at 0.7), or 212 (at 0.5). The keyword rule cannot flag more, because a tweet with no urgency
  word gets no score. Note: 44 % of the test tweets are rumors (19 % in the whole dataset), so precision would be
  lower on a real stream. Random precision (0.43) shows this base rate.
* **Does it delay the pipeline?** One 2,000-post batch (= 1,000 posts/s), median of 20: cleaning 20 ms, LSH 107 ms, the model
  **+40 ms** (2 % of the 2 s trigger). The same model through `PipelineModel.transform`: +258 ms. Training is offline.
  **In the stream** (`RunAll`, 1,000 posts/s, 90 s, first 3 batches ignored, `model=on|off`, two pairs run back to back
  on 20 Dec, `batches.csv` labels `model-on*` / `model-off*`):

  | Q1 at 1,000 posts/s | run 1: median (p90) | run 2: median (p90) |
  |---|---|---|
  | without the model | 612 ms (858) | 656 ms (935) |
  | with the model | 640 ms (798) | 686 ms (1,024) |
  | difference | **+28 ms** | **+30 ms** |

  The model adds about 30 ms (1.5 % of the 2 s trigger). Between the two runs the time changes by 40 ms, more
  than the model adds. (`latency_ms` cannot show the cost of the model: Q1 takes that timestamp before LSH and the model run.)
* **Spread features tested** (`features=spread|both`, `SpreadFeatures.scala`): retweets and replies in the first hour,
  from the ArCOV19 propagation networks (the tweet time is inside the Twitter id: `(id >> 22) + 1288834974657`).
  Spread alone: AUC 0.521 (≈ random); text + spread: 0.714 (no gain). In this data false tweets do not spread faster
  (mean retweets in the first hour: False 1.2, True 3.4). See `evaluation/results/rumor_model_features.csv`.
* **No account features:** the dataset has no author ids.

## 7. Performance

Q1 and Q2 together (`RunAll`, one JVM, 16-core laptop), replayer at three rates, 90 s each, first 3 batches ignored
(`evaluation/bench_batches.sh`, `evaluation/results/batches.csv`). A query keeps up with the stream while its batch
time stays below its trigger (Q1: 2 s, Q2: 5 s). End-to-end latency = replayer sent → Q1 decided.

| input rate | Q1 batch time, median (p90) | Q1 posts / batch | Q2 batch time, median (p90) | end-to-end latency, median | keeps up? |
|---|---|---|---|---|---|
| 100 posts/s | 602 ms (926) | 197 | 945 ms (1,049) | **1.25 s** | yes |
| 300 posts/s | 693 ms (852) | 597 | 1,099 ms (1,210) | **1.29 s** | yes |
| 1,000 posts/s | 923 ms (1,203) | 1,968 | 1,303 ms (1,575) | **1.37 s** | yes |

Before the optimizations of 3 Dec (`label = before` in `batches.csv`: matching twice, slow Windows checkpoint
writes, Kafka fetch waits, `sbt run`), Q1 needed a median 2.7 s / 2.4 s / 3.3 s per batch at these rates and fell
behind at 1,000 posts/s. Figure: `evaluation/results/fig_throughput.png`.

## 8. How to run

Needs: Docker, Java 17, sbt 1.9, Spark 3.4.1 (`SPARK_HOME` set), Python 3.12. Commands from the repo root
(Git Bash on Windows). On Windows the Docker MongoDB uses host port **27018**, because 27017 is often taken by a
local MongoDB service.

```bash
# 1. Kafka + MongoDB (creates topics posts x6, matched x3, alerts; collections, indexes, default settings)
docker compose up -d

# 2. Python environment (replayer, dashboard, figures)
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt          # Linux/macOS: .venv/bin/...

# 3. Data (AraFacts + ArCOV19-Rumors) into data/raw/
bash data/download_data.sh

# 4. Build the Spark jar, then the offline steps (once)
bash spark/submit.sh build
bash spark/submit.sh rumorradar.BuildClaimIndex                   # LSH index + MongoDB claims
bash spark/submit.sh rumorradar.TrainRumorModel                   # rumor model -> models/rumor_lr

bash spark/submit.sh rumorradar.EvaluateModel                     # model weights per word for the dashboard + section 6 tables

# 5. Everything live: Docker + dashboard (http://localhost:8501) + Spark Q1 and Q2. Then press "Start the stream".
bash start.sh                                                     # or: bash start.sh resume=true  (continue the last run)
```

The parts can also be started alone:

```bash
bash spark/submit.sh rumorradar.RunAll                            # Q1 + Q2
.venv/Scripts/python producer/replayer.py --rate 100              # commands while it runs: rate 300, burst 200, stats, quit
.venv/Scripts/streamlit run dashboard/app.py
bash spark/submit.sh rumorradar.BatchAnalytics                    # Spark SQL on the newest run (run=r3 for another one)
```

**Plug the laptop in** before a demo or a measurement: on battery, batches were 10 to 20 times slower.

Delete all runs (keep the claims): `rm -rf checkpoints` and
`docker exec -i rr-mongodb mongosh rumor_radar < infra/reset-stream-data.js`.

Options are `key=value` arguments, for example `bash spark/submit.sh rumorradar.RunAll alertAccounts=100`
or `bash spark/submit.sh rumorradar.Q1Ingest sink=console` (Q1 alone, printing to the terminal).

## 9. Reproduce the numbers and figures

```bash
bash spark/submit.sh rumorradar.EvaluateSketches                  # section 5 -> lsh_*.csv, hll_vs_exact.csv, bloom_vs_exact.csv
bash spark/submit.sh rumorradar.TrainRumorModel save=false        # section 6 (features=text|spread|both)
bash spark/submit.sh rumorradar.EvaluateModel                     # section 6 -> ml_value.csv, ml_thresholds.csv, stage_cost.csv, ml_need.csv, ml_baselines.csv
for m in on off; do EXTRA="model=$m" bash evaluation/bench_batches.sh model-$m 1000 90 submit; done   # section 6, model cost in the stream
for r in 100 300 1000; do bash evaluation/bench_batches.sh final $r 90 submit; done    # section 7 -> batches.csv
bash spark/submit.sh rumorradar.BatchAnalytics                    # hll_check -> hll_stream_check.csv
.venv/Scripts/python evaluation/plot_figures.py                   # fig_lsh_scurve, fig_hll, fig_bloom, fig_throughput
```

## 10. Repository layout

| Path | What it does |
|---|---|
| `docker-compose.yml` | Kafka (KRaft, one broker) + topic creation + MongoDB |
| `infra/mongo-init.js` | collections, indexes, default settings (runs on first start; can be re-run) |
| `infra/reset-stream-data.js` | empties the stream collections for a clean run |
| `data/download_data.sh` | downloads AraFacts and ArCOV19-Rumors into `data/raw/` |
| `data/samples/` | small sample of both datasets |
| `producer/replayer.py` | replays tweets into Kafka: rate, shares, late posts, bursts, control file |
| `spark/build.sbt` | Scala 2.12 / Spark 3.4.1 / Kafka source / MLlib / MongoDB connector 10.3 |
| `spark/submit.sh` | builds the jar and runs any job with `spark-submit` |
| `spark/.../Common.scala` | Spark session, Kafka sources, JSON schemas, per-batch progress printing |
| `spark/.../ArabicText.scala` | Arabic normalization (step 4) |
| `spark/.../RepostFilter.scala` | Bloom filter for reposts (step 5) |
| `spark/.../ClaimMatcher.scala` | MinHash LSH matching (step 6) |
| `spark/.../RumorModel.scala` | rumor-model features and fast scorer (step 7) |
| `spark/.../Q1Ingest.scala` | streaming Q1 (steps 3–9) |
| `spark/.../Q2Windows.scala` | streaming Q2, stateful windows + alerts (steps 10–11) |
| `spark/.../RunAll.scala` | Q1 + Q2 in one application |
| `spark/.../MongoSide.scala` | reads `settings`, writes per-batch metrics |
| `spark/.../BuildClaimIndex.scala` | batch: LSH index + MongoDB `claims` (step 0) |
| `spark/.../TrainRumorModel.scala` | batch: trains and evaluates the rumor model (section 6) |
| `spark/.../SpreadFeatures.scala` | spread features from the propagation networks (section 6) |
| `spark/.../BatchAnalytics.scala` | batch: Spark SQL over MongoDB → `insights` (step 12) |
| `spark/.../EvaluateSketches.scala` | batch: LSH / HLL / Bloom vs exact (section 5) |
| `spark/.../Runs.scala` | runs: new collections, indexes, checkpoints, requests from the dashboard |
| `spark/.../EvaluateModel.scala` | batch: value and cost of the rumor model, weight of every word (section 6) |
| `start.sh` | starts Docker, the dashboard and Spark |
| `dashboard/app.py` | Streamlit dashboard: frame and controls (step 13) |
| `dashboard/app_pages/`, `dashboard/ui/` | the six pages; the radar and the architecture drawing (JavaScript) |
| `dashboard/rr.py`, `dashboard/widgets.py` | MongoDB / Kafka / replayer helpers; Python side of the two drawings |
| `dashboard/README.md` | every page, control and number of the dashboard, explained |
| `evaluation/` | benchmark script, figure script, results (CSV + PNG) |
| `docs/` | the approved proposal, AI-usage log |
| `paper/` | demo paper (LaTeX, ACM sigconf) and its figure, with the script that captures it |

## 11. Data

* **AraFacts** — 6,222 claims from 5 Arabic fact-checking sites (Misbar 2,952, Fatabyyano 1,503, FactuelAFP 973,
  Verify-sy 707, Maharat-news 87), with veracity labels (False 4,037, Partly-false 1,891, True 198, ...) and the
  URL of each fact-check article. <https://gitlab.com/bigirqu/AraFacts>
* **ArCOV19-Rumors** — 9,414 Arabic COVID-19 tweets with their **text**, linked to 138 verified claims and labeled
  True / False / Other, plus propagation networks (retweet and reply ids).
  <https://gitlab.com/bigirqu/ArCOV-19/-/tree/master/ArCOV19-Rumors>

`data/download_data.sh` downloads both (the propagation networks with one sparse `git clone`, because many small
HTTP downloads hit GitLab's rate limit). `data/samples/` holds a small sample for a quick look.

## 12. Known limitations

* **Long posts and Jaccard.** A long post that contains a short claim plus many other words gets a low Jaccard
  (median claim: 11 words, median tweet: 29), so it can fall under the 0.5 threshold.
* **The rumor model** catches about 29 % of new rumors at threshold 0.7 (precision 77 %). It is a triage signal
  for humans, not a verdict. It has no account features (none in the data).
* **Replayed data loops.** The replayer cycles over the same 9,414 tweets; at 300 posts/s each tweet comes back every
  ~30 s, so normal claims also reach dozens of accounts per window. The alert threshold must grow with the rate
  (this is why it is a dashboard slider).
* **Matched duplicates.** If Q1 re-runs a batch after a crash, a match can be sent twice to `matched`: distinct
  accounts (HLL) are not affected, `posts` can be slightly higher.
* **One machine.** Everything runs in local mode on one laptop; Q1 and Q2 share one JVM. Results depend on free
  memory (close other heavy applications before measuring).

## 13. Credits and AI use

Datasets: AraFacts (Sheikh Ali et al., WANLP 2021) and ArCOV19-Rumors (Haouari et al., WANLP 2021), Qatar University bigIR group.
AI assistance (Claude, via Claude Code) was used for parts of the code, the evaluation scripts and this README; every
part was run and checked before committing. The log is in [`docs/ai_usage.md`](docs/ai_usage.md) and the use is
acknowledged in the paper.
