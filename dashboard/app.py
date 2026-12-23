"""Rumor Radar dashboard (Streamlit): the frame around the pages, and the controls.

Pages (dashboard/app_pages)
  live.py          what is spreading now: radar, ranking, incoming posts
  follow.py        send one post through the real pipeline and see every step
  architecture.py  the data flow with live numbers, and the shape of the event at every stage
  insights.py      findings from the stored data (MongoDB + Spark SQL), review queue, comparison of runs
  model.py         where machine learning is used, what it adds, what it costs
  sketches.py      LSH / HyperLogLog / Bloom filter against the exact methods

Controls (sidebar) change the RUNNING system:
  New run               -> MongoDB `requests` -> RunAll opens new collections and restarts the stream from zero
  thresholds            -> MongoDB `settings` -> read by Q1 and Q2 at every micro-batch
  stream, speed, burst  -> producer/control.txt -> read by the replayer

Run (repo root):  bash start.sh      or only this page:  .venv/Scripts/streamlit run dashboard/app.py
"""
import streamlit as st

import rr

st.set_page_config(page_title="Rumor Radar", page_icon=":material/radar:", layout="wide")

# Plain words in the navigation, like the section names on a front page: no icon on every item.
page = st.navigation([
    st.Page("app_pages/live.py", title="Live", default=True,
            help="Which debunked rumors are spreading right now, and the posts arriving."),
    st.Page("app_pages/follow.py", title="Follow a post",
            help="Send a post through Kafka and Spark and see what every step did to it."),
    st.Page("app_pages/architecture.py", title="Architecture",
            help="The data flow with live numbers, and the event at every stage."),
    st.Page("app_pages/insights.py", title="Insights",
            help="Findings from the stored posts, the review queue, and past runs."),
    st.Page("app_pages/model.py", title="Machine learning",
            help="Where the model sits, what it adds and what it costs."),
    st.Page("app_pages/sketches.py", title="Approx vs exact",
            help="MinHash LSH, HyperLogLog and the Bloom filter against exact methods."),
], position="top")
rr.desk_css()

try:
    all_runs = rr.runs()
except Exception as e:
    st.error(f"MongoDB is not reachable at {rr.MONGO_URI}. Start it with `docker compose up -d`.\n\n{e}")
    st.stop()


def open_new_run():
    """Button callback: runs before the page is drawn, so every widget already shows the new run."""
    created = rr.new_run()
    if created:
        st.session_state.run = created
        if not rr.stream_flowing():
            rr.start_replayer(st.session_state.get("rate", 100))
    else:
        st.session_state.run_error = True


# ------------------------------------------------------------------------------------------------- sidebar
ids = [r["_id"] for r in all_runs]
if st.session_state.get("run") not in ids:
    st.session_state.run = ids[0] if ids else None
# Spark was restarted -> a newer run exists: follow it, unless the user is looking at an old run on purpose
if ids and st.session_state.get("newest_run") != ids[0]:
    st.session_state.newest_run = st.session_state.run = ids[0]

with st.sidebar:
    # Masthead: the name of the desk, then the dateline — which run is on screen and whether it is live.
    live = rr.spark_live()
    started = rr.run_doc().get("started_at")
    st.html(f'''<div class="rr-masthead">
      <div class="name">Rumor Radar</div><hr>
      <div class="dek">Arabic rumor desk</div>
      <div class="line"><i class="{"on" if live else ""}"></i>{"live" if live else "Spark is not running"}
        &middot; {rr.esc(rr.run_id() or "no run")}
        &middot; {started:%d %b %H:%M} UTC</div>
    </div>''' if started else f'''<div class="rr-masthead">
      <div class="name">Rumor Radar</div><hr>
      <div class="dek">Arabic rumor desk</div>
      <div class="line"><i></i>{"live" if live else "Spark is not running"} &middot; no run yet</div>
    </div>''')

    st.button("New run", type="primary", width="stretch", on_click=open_new_run,
              disabled=not live,
              help="Creates new MongoDB collections, empties the windows and the Bloom filter, and streams the data again.")
    if st.session_state.pop("run_error", False):
        st.error("Spark did not answer within 30 seconds.")
    if ids:
        names = {r["_id"]: f"{r['_id']}  ·  {r['started_at']:%d %b %H:%M} UTC" for r in all_runs}
        st.selectbox("Run on screen", ids, key="run", format_func=names.get,
                     help="Every run has its own collections, so old runs can still be opened.")

    st.divider()
    flowing = rr.stream_flowing()
    rate = st.number_input("Posts per second", 10, 2000, 100, 50, key="rate",
                           on_change=lambda: rr.send_control(f"rate {st.session_state.rate}"))
    if flowing:
        st.button("Stop the stream", width="stretch", on_click=rr.send_control, args=("quit",))
    else:
        st.button("Start the stream", width="stretch", on_click=rr.start_replayer, args=(rate,),
                  disabled=not live)
    size = st.slider("Rumor wave: accounts", 50, 500, 200, 50,
                     help="One debunked claim, reworded differently by this many accounts within 30 seconds.")
    st.button("Launch a rumor wave", width="stretch", disabled=not flowing,
              on_click=rr.send_control, args=(f"burst {size}",))

    st.divider()
    st.slider("Same rumor if similarity is at least", 0.30, 0.90, float(rr.setting("pipeline", "min_similarity", 0.5)), 0.05,
              key="min_sim", on_change=rr.save_setting, args=("pipeline", "min_similarity", "min_sim"),
              help="Q1: Jaccard similarity to a debunked claim.")
    st.slider("Send to review if probability is at least", 0.50, 0.95, float(rr.setting("pipeline", "likely_rumor", 0.7)), 0.05,
              key="likely", on_change=rr.save_setting, args=("pipeline", "likely_rumor", "likely"),
              help="Q1: rumor probability of the model, for posts with no match.")
    st.slider("Alert at this many accounts in 10 min", 10, 500, int(rr.setting("alerts", "alert_accounts", 50)), 10,
              key="alert", on_change=rr.save_setting, args=("alerts", "alert_accounts", "alert"),
              help="Q2: distinct accounts posting the same claim in one window.")
    st.caption("Spark reads these three at every micro-batch.")

page.run()
