"""Follow a post: publish ONE post to Kafka and show what every step of the pipeline did to it.

Nothing is simulated here: the text goes to Kafka `posts`, Spark Q1 decides, we read the stored document from MongoDB.
The page only recomputes the EXPLANATION (shared words, weight of each word) from the same numbers Spark uses.
"""
import json
import math
import random
import re
import time
import uuid

import streamlit as st

import rr

# same list as RumorModel.UrgencyWords and ClaimMatcher.StopWords (Scala)
URGENCY = {"عاجل", "انشروا", "انشر", "انشري", "شاركوا", "شارك", "حصري", "خطير", "تحذير", "احذروا", "انتبهوا", "سارعوا", "فورا"}
STOP = set("""في من علي الي عن ان او ثم مع هذا هذه ذلك تلك التي الذي الذين كان كانت يكون قد لا ما لم لن هو هي هم انه انها
بعد قبل عند كل بين حتي اذا و يا تم ايضا غير منذ وفي ومن وعلي به بها له لها فيه فيها منه منها عليه عليها الا اي لقد وقد وهو وهي ولا اما""".split())


def words_of(text_norm):
    """Distinct words without stop words and 1-letter words: what LSH and the model see."""
    return list(dict.fromkeys(w for w in text_norm.split() if len(w) > 1 and w not in STOP))


def explain_model(text, text_norm):
    """The model is a weighted sum, so each word's part can be read off: [(word, part)], probability."""
    words = words_of(text_norm)
    weight = {d["_id"]: d["weight"] for d in rr.database().model_words.find(
        {"_id": {"$in": words + ["__intercept", "__urgency", "__link", "__excl"]}})}
    if "__intercept" not in weight:
        return None, None
    parts = [(w, weight[w]) for w in words if w in weight]
    urgent = sum(w in URGENCY for w in text_norm.split())
    if urgent:
        parts.append((f"{urgent} urgency word(s)", urgent * weight["__urgency"]))
    if re.search(r"(?i)(https?://|www\.|t\.co/)", text):
        parts.append(("has a link", weight["__link"]))
    if "!" in text:
        parts.append(("exclamation marks", min(5, text.count("!")) * weight["__excl"]))
    z = weight["__intercept"] + sum(p for _, p in parts)
    return sorted(parts, key=lambda p: -abs(p[1])), 1 / (1 + math.exp(-z))


# ------------------------------------------------------------------------------------------------- example buttons
def fill(kind):
    if kind == "known":                                  # a random debunked claim, reworded
        doc = next(rr.database().claims.aggregate([{"$match": {"label": "False", "tokens.8": {"$exists": True}}}, {"$sample": {"size": 1}}]))
        words = doc["claim"].split()
        del words[random.randrange(len(words))]
        st.session_state.post_text = random.choice(["عاجل: ", "انتشر خبر أن ", "يقولون إن "]) + " ".join(words) + " انشروها"
    elif kind == "new":                                  # a post the model flagged and LSH did not
        doc = next(rr.coll("posts").aggregate([{"$match": {"status": "likely_rumor", "rumor_prob": {"$gte": 0.85}}}, {"$sample": {"size": 1}}]), None)
        st.session_state.post_text = doc["text"] if doc else "عاجل انشروا قبل الحذف شرب الماء الساخن مع الليمون يقتل فيروس كورونا"
    else:
        st.session_state.post_text = "أجواء جميلة اليوم في نابلس، رحنا على السوق واشترينا كنافة للعيلة"


CSS = """<style>
  .st{display:grid;grid-template-columns:150px 1fr;gap:24px;padding:18px 0;border-top:1px solid #d5dce2}
  .st h4{margin:0;font-size:1rem;font-weight:600}.st h4+p{margin:4px 0 0;font-size:.82rem;color:#4d5964}
  .st pre{margin:0;font-family:'IBM Plex Mono',Consolas,monospace;font-size:.8rem;line-height:1.6;white-space:pre-wrap;background:#f1f4f6;padding:12px}
  .ar{direction:rtl;line-height:2;font-size:1.05rem}
  .ar mark{background:#f9d9d5;color:inherit;padding:1px 4px}.ar s{color:#6b7680;text-decoration:none}
  .k{color:#4d5964;font-size:.82rem;margin:10px 0 2px}
  .lanes{display:flex;gap:6px}.lanes span{flex:1;padding:8px 0;text-align:center;background:#e8edf1;font-size:.82rem;color:#4d5964}
  .lanes span.on{background:#16324f;color:#fff;font-weight:600}
  .w{display:grid;grid-template-columns:1fr 130px 1fr;align-items:center;gap:8px;font-size:.88rem;padding:2px 0}
  .w b{font-weight:500;text-align:center}.w div{height:12px;display:flex}.w .l{justify-content:flex-end}
  .w .l i{background:#8b96a1}.w .r i{background:#d98a00}.w i{display:block;height:12px}
  .big{font-size:1.5rem;font-weight:600}
</style>"""


def step(title, where, body):
    return f'<div class="st"><div><h4>{title}</h4><p>{where}</p></div><div>{body}</div></div>'


def show(msg, doc, seconds):
    name, colour, why = rr.STATUS[doc["status"]]
    match, post_words = doc.get("match") or {}, words_of(doc["text_norm"])
    claim = rr.claim(match["claim_id"]) if match else {}
    with st.container(border=True):
        st.html(f'<div class="big" style="color:{colour if doc["status"] != "likely_rumor" else "#8f5a00"}">{name}</div><div>{why}</div>')
        if doc["status"] in ("known_rumor", "verified_true"):
            rr.arabic(claim.get("claim"), "1.1rem")
            st.markdown(f"Label: **{claim.get('label')}** · checked by **{claim.get('source')}** · [read the fact-check]({claim.get('source_url')})")
        st.caption(f"{seconds:.1f} seconds from the click to this answer, through Kafka, Spark and MongoDB.")

    html = [CSS]
    html.append(step("1. The event", "JSON message", f"<pre>{rr.esc(json.dumps(msg, ensure_ascii=False, indent=2))}</pre>"))

    p = doc["kafka_partition"]
    lanes = "".join(f'<span class="{"on" if i == p else ""}">{i}</span>' for i in range(6))
    html.append(step("2. Kafka", "topic <code>posts</code>, 6 partitions",
                     f'<div class="lanes">{lanes}</div><p class="k">hash({rr.esc(msg["author_id"])}) chose partition {p}, offset {doc["kafka_offset"]:,}. '
                     "Every post of this account goes there, so its posts stay in order.</p>"))

    html.append(step("3. Clean the Arabic", "NLP, Spark functions",
                     f'<p class="k">Before</p><div class="ar">{rr.esc(msg["text"])}</div>'
                     f'<p class="k">After: one spelling for أ إ آ, ة, ى. No marks, links or emoji.</p><div class="ar">{rr.esc(doc["text_norm"])}</div>'))

    repost = doc["status"] == "duplicate"
    html.append(step("4. Seen before?", "Bloom filter, 1.2 MB",
                     ("<b>Yes.</b> This account already sent this text, so the next steps are skipped and it is not counted as spread." if repost else
                      "<b>No.</b> At least one of the 7 bits of (account, text) was still 0, so this pair is certainly new.")))

    if not repost:
        if match:
            claim_words = claim.get("tokens") or []
            shared = set(post_words) & set(claim_words)
            def paint(words):
                return " ".join(f"<mark>{rr.esc(w)}</mark>" if w in shared else f"<s>{rr.esc(w)}</s>" for w in words)
            union = len(set(post_words) | set(claim_words))
            body = (f'<p class="k">Post</p><div class="ar">{paint(post_words)}</div>'
                    f'<p class="k">Closest checked claim, {match["claim_id"]}</p><div class="ar">{paint(claim_words)}</div>'
                    f'<p class="k">Similarity = shared words / all words = {len(shared)} / {union} = <b>{match["similarity"]:.2f}</b></p>')
        else:
            body = "None of its 20 band keys is in the claim index, so no claim is worth comparing. 6,222 comparisons saved."
        html.append(step("5. Known rumor?", "MinHash LSH, 6,222 claims", body))

        if doc["status"] in ("known_rumor", "verified_true"):
            html.append(step("6. Looks like a rumor?", "ML model", "Not needed: fact-checkers already answered this one."))
        else:
            parts, prob = explain_model(doc["text"], doc["text_norm"])
            body = f'Rumor probability <b>{doc["rumor_prob"]:.2f}</b>'
            if parts:
                top = max(abs(v) for _, v in parts)
                body += '<div class="w" style="color:#4d5964"><span style="text-align:right">less like a rumor</span><b></b><span>more like a rumor</span></div>'
                for w, v in parts[:9]:
                    bar = f'<i style="width:{100 * abs(v) / top:.0f}%"></i>'
                    body += f'<div class="w"><div class="l">{bar if v < 0 else ""}</div><b dir="auto">{rr.esc(w)}</b><div class="r">{bar if v > 0 else ""}</div></div>'
                body += f'<p class="k">The model adds the weights of the words, then a sigmoid. Recomputed on this page: {prob:.2f}.</p>'
            html.append(step("6. Looks like a rumor?", "ML model, logistic regression", body))

    stored = {k: doc.get(k) for k in ("_id", "status", "match", "rumor_prob", "kafka_partition", "latency_ms")}
    html.append(step("7. Stored", "MongoDB <code>" + rr.coll("posts").name + "</code>",
                     f"<pre>{rr.esc(json.dumps(stored, ensure_ascii=False, indent=2, default=str))}</pre>"))
    st.html("".join(html))


# ------------------------------------------------------------------------------------------------- the page
st.header("Send a post through the real pipeline", anchor=False)
st.session_state.setdefault("visitor", "visitor_" + uuid.uuid4().hex[:6])          # one account per browser session
with st.container(horizontal=True, vertical_alignment="center"):
    st.markdown("Fill in:")
    st.button("A debunked rumor, reworded", on_click=fill, args=("known",))
    st.button("A rumor nobody debunked yet", on_click=fill, args=("new",))
    st.button("An ordinary post", on_click=fill, args=("plain",))
text = st.text_area("Post text in Arabic", key="post_text", height=100, placeholder="الصق أي منشور هنا")
with st.container(horizontal=True, vertical_alignment="center"):
    send = st.button("Send it", type="primary", icon=":material/send:", disabled=not text.strip() or not rr.is_live())
    st.caption("Send the same text twice to see the Bloom filter catch the repost." if rr.is_live()
               else "Needs a running Spark and its current run on screen.")

if send:
    t0 = time.time()
    message, stored_doc = rr.publish(text, st.session_state.visitor), None
    with st.spinner("In Kafka. Waiting for Spark's next batch"):
        while stored_doc is None and time.time() - t0 < 60:
            stored_doc = rr.coll("posts").find_one({"_id": message["post_id"]})      # _id index
            time.sleep(0.1)
    if stored_doc:
        st.session_state.followed = (message, stored_doc, time.time() - t0)
    else:
        st.session_state.pop("followed", None)
        st.error("No answer after 60 seconds. Look at the terminal where Spark runs.")

if "followed" in st.session_state:
    show(*st.session_state.followed)
