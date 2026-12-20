"""The two drawings that Streamlit has no widget for, as custom components (HTML + CSS + JavaScript in dashboard/ui)."""
import os

import streamlit as st

UI = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ui")


def _read(name):
    with open(os.path.join(UI, name), encoding="utf-8") as f:
        return f.read()


_radar = st.components.v2.component("rr_radar", css=_read("radar.css"), js=_read("radar.js"),
    html='<div class="wrap">\n<svg viewBox="0 0 640 640" role="group" aria-label="Radar of spreading claims"></svg>'
         '<div class="tip"></div></div>')
_flow = st.components.v2.component("rr_flow", css=_read("flow.css"), js=_read("flow.js"),
    html='<div class="wrap">\n<svg viewBox="0 0 1190 590" role="group" aria-label="Architecture of Rumor Radar"></svg></div>')


def radar(claims, limit, key):
    """claims: [{id, accounts, posts, text}] in rank order. Returns the claim id that was clicked, or None."""
    return _radar(data={"claims": claims, "limit": limit}, key=key, on_picked_change=lambda: None).picked


def flow(numbers, rates, key):
    """numbers: text inside each box; rates: posts per second on the arrows. Returns the box that was clicked."""
    node = (st.session_state.get(key) or {}).get("node") or "q1"
    _flow(data={"numbers": numbers, "rates": rates, "node": node}, key=key, on_node_change=lambda: None)
    return node
