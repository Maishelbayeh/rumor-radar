"""Live: which debunked rumors are spreading right now, and the posts as they arrive. Redrawn every 2 seconds."""
import pandas as pd
import streamlit as st

import rr
import widgets


def headline(claims, limit):
    """One sentence an editor can use: what is the most urgent thing right now?"""
    if not claims:
        return "No debunked rumor is circulating in the last 10 minutes."
    top = claims[0]
    if top["accounts"] >= limit:
        return f"{top['accounts']} accounts spread one debunked rumor in 10 minutes, {top['accounts'] / limit:.1f}x the alert level"
    return f"The busiest debunked rumor reached {top['accounts']} accounts in 10 minutes. The alert level is {limit}."


def ranking(claims, limit):
    """The list beside the radar: rank, claim text, who debunked it, accounts as a bar against the threshold."""
    rows = []
    scale = max(limit * 1.15, claims[0]["accounts"]) if claims else 1
    for i, c in enumerate(claims[:6], 1):
        doc = rr.claim(c["_id"])
        hot = c["accounts"] >= limit
        rows.append(f"""
        <div class="row">
          <span class="rank {'hot' if hot else ''}">{i}</span>
          <div class="body">
            <div class="text" dir="rtl" lang="ar">{rr.esc(doc.get('claim'))}</div>
            <div class="bar"><i style="width:{100 * c['accounts'] / scale:.1f}%" class="{'hot' if hot else ''}"></i>
              <u style="left:{100 * limit / scale:.1f}%"></u></div>
            <div class="meta"><b>{c['accounts']} accounts</b> · {c['posts']} posts{' · <b class="al">ALERT</b>' if hot else ''}
              · <a href="{rr.esc(doc.get('source_url'))}" target="_blank" rel="noopener">debunked by {rr.esc(doc.get('source'))}</a></div>
          </div>
        </div>""")
    st.html("""<style>
      .row{display:flex;gap:12px;padding:10px 0;border-bottom:1px solid #e3e8ec}
      .rank{flex:none;width:26px;height:26px;border-radius:50%;background:#3c5a78;color:#fff;font-weight:600;
            display:grid;place-items:center;font-size:14px}
      .rank.hot,.bar i.hot{background:#c5281c}
      .body{flex:1;min-width:0}
      .text{display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;line-height:1.6;font-weight:500}
      .bar{position:relative;height:6px;background:#e8edf1;margin:8px 0 6px}
      .bar i{position:absolute;inset:0 auto 0 0;background:#3c5a78}
      .bar u{position:absolute;top:-3px;width:2px;height:12px;background:#17212b}
      .meta{font-size:.82rem;color:#4d5964}
      .al{color:#a81f15}
      .meta a{color:#1d5fa8}
    </style>""" + "".join(rows))


def incoming():
    """The newest decisions. Plain posts are the large majority, so every status gets a fixed number of places."""
    fields = {"status": 1, "match": 1, "rumor_prob": 1, "text": 1, "sent_at_ms": 1}
    newest = list(rr.coll("posts").find({}, fields).sort("processed_at", -1).limit(400))      # index processed_at
    places = {"known_rumor": 4, "likely_rumor": 4, "duplicate": 2, "verified_true": 1, "unknown": 2}
    shown = [p for status, n in places.items() for p in [p for p in newest if p["status"] == status][:n]]
    rows = []
    for p in sorted(shown, key=lambda p: p["sent_at_ms"], reverse=True):
        name, colour, _ = rr.STATUS[p["status"]]
        detail = ""
        if p["status"] in ("known_rumor", "verified_true"):
            detail = f"{p['match']['similarity']:.0%} same words"
        elif p.get("rumor_prob") is not None:
            detail = f"p = {p['rumor_prob']:.2f}"
        rows.append(f"""<tr><td><i style="background:{colour}"></i>{name}</td><td>{detail}</td>
                        <td class="txt" dir="rtl" lang="ar">{rr.esc(p['text'][:170])}</td></tr>""")
    st.html("""<style>
      .tape{width:100%;border-collapse:collapse;table-layout:fixed}
      .tape td{padding:7px 10px 7px 0;border-bottom:1px solid #e3e8ec;font-size:.86rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
      .tape td:nth-child(1){width:118px;font-weight:600}.tape td:nth-child(2){width:120px;color:#4d5964}
      .tape i{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:8px}
    </style><table class="tape">""" + "".join(rows) + "</table>")


def decisions_chart(batches):
    """Flagged posts per micro-batch, stacked by status."""
    df = pd.DataFrame([{"at": b["at"], "Known rumor": b["known_rumor"], "Needs review": b["likely_rumor"],
                        "Repost": b["duplicates"]} for b in batches])
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis"},
        "grid": {"top": 36, "left": 8, "right": 8, "bottom": 4, "containLabel": True},
        "dataset": {"source": df},
        "xAxis": {"type": "time"}, "yAxis": {"type": "value", "name": ""},
        "series": [{"type": "bar", "stack": "s", "name": name, "encode": {"x": "at", "y": name}, "barMaxWidth": 10,
                    "itemStyle": {"color": rr.STATUS[key][1], "borderRadius": 0}}
                   for key, name in [("known_rumor", "Known rumor"), ("likely_rumor", "Needs review"), ("duplicate", "Repost")]],
    }, height=300, key="decisions", alt="Flagged posts in each two-second batch, by decision")


@st.dialog("Spread of one rumor", width="large")
def claim_details(claim_id):
    doc = rr.claim(claim_id)
    rr.arabic(doc.get("claim"), "1.15rem")
    st.markdown(f"Debunked by **{doc.get('source')}** · [read the fact-check]({doc.get('source_url')})")
    windows = list(rr.coll("claim_windows").find({"claim_id": claim_id}).sort("window_start", 1))   # index (claim_id, window_start)
    df = pd.DataFrame([{"window": w["window_end"], "Accounts": w["accounts"], "Posts": w["posts"]} for w in windows])
    limit = int(rr.setting("alerts", "alert_accounts", 50))
    st.echarts_chart({
        "legend": {"top": 0, "left": 0}, "tooltip": {"trigger": "axis"}, "dataset": {"source": df},
        "grid": {"top": 40, "left": 8, "right": 90, "bottom": 4, "containLabel": True},
        "xAxis": {"type": "time"}, "yAxis": {"type": "value"},
        "series": [{"type": "line", "name": "Accounts", "encode": {"x": "window", "y": "Accounts"}, "showSymbol": False,
                    "itemStyle": {"color": "#c5281c"},
                    "markLine": {"symbol": "none", "data": [{"yAxis": limit, "name": f"alert: {limit}"}], "label": {"formatter": "{b}"}}},
                   {"type": "line", "name": "Posts", "encode": {"x": "window", "y": "Posts"}, "showSymbol": False,
                    "itemStyle": {"color": "#3c5a78"}}],
    }, height=300, alt=f"Accounts and posts per 10-minute window for claim {claim_id}")
    st.caption("Each point is one 10-minute window, at the minute it ends (UTC). The newest windows are still filling.")
    st.markdown("**How people reworded it**")
    for p in rr.coll("posts").aggregate([
            {"$match": {"match.claim_id": claim_id, "status": "known_rumor"}},
            {"$group": {"_id": "$text_norm", "text": {"$first": "$text"}, "similarity": {"$first": "$match.similarity"},
                        "accounts": {"$addToSet": "$author_id"}}},
            {"$project": {"text": 1, "similarity": 1, "accounts": {"$size": "$accounts"}}},
            {"$sort": {"accounts": -1, "similarity": 1}}, {"$limit": 5}]):
        rr.arabic(p["text"])
        st.caption(f"{p['similarity']:.0%} of the words are the same · {p['accounts']} accounts")


@st.fragment(run_every=2)
def board():
    limit = int(rr.setting("alerts", "alert_accounts", 50))
    batches, total = rr.batches(), rr.totals()
    if not batches:
        rr.no_data("No posts in this run yet.")
        return
    claims = rr.spreading()
    st.header(headline(claims, limit), anchor=False)

    recent = batches[-15:]                                                  # the last ~30 seconds
    seconds = max(2.0, (recent[-1]["at"] - recent[0]["at"]).total_seconds())
    speed = sum(b["posts"] for b in recent[1:]) / seconds if len(recent) > 1 else recent[0]["posts"] / 2
    k = st.columns(5)
    k[0].metric("Posts checked", f"{total['posts']:,}", border=True)
    k[1].metric("Posts per second", f"{speed:,.0f}" if rr.is_live() else "run ended", border=True)
    k[2].metric("Known rumors caught", f"{total['known_rumor']:,}", border=True)
    k[3].metric("Sent to review", f"{total['likely_rumor']:,}", border=True)
    k[4].metric("Post to decision", f"{batches[-1]['latency_p50_ms'] / 1000:.1f} s", border=True,
                help="Median of the last batch: from the moment the post was sent until Spark decided.")

    left, right = st.columns([6, 5], gap="large")
    with left:
        picked = widgets.radar([{"id": c["_id"], "accounts": c["accounts"], "posts": c["posts"],
                                 "text": rr.claim(c["_id"]).get("claim", "")} for c in claims], limit, key="radar")
        st.caption("The closer to the centre, the more accounts. Inside the red circle = alert. Click a dot for its history.")
    with right:
        st.subheader("Debunked rumors in circulation", anchor=False)
        ranking(claims, limit)
    if picked:
        claim_details(picked)

    left, right = st.columns([6, 5], gap="large")
    with left:
        st.subheader("Arriving now", anchor=False)
        incoming()
    with right:
        st.subheader("Flagged posts per batch", anchor=False)
        decisions_chart(batches)


board()
