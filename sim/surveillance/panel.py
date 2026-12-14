"""
B5 panel (Streamlit): price, alerts and their explanations.

  uv run surveillance panel            # then open http://localhost:8501

Modes:
  * Live: follows the engine-events and alerts topics (start `surveillance live` and a simulation first).
  * Replay: scores one day from data/raw with the frozen model, the same code the live detector runs. Ground-truth
    labels can be shown next to the alerts; they are read from the label files for evaluation only and never reach
    the detector.
"""
from __future__ import annotations

import json
import threading
import uuid
from collections import deque

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

from marketcore.rawdata import events_path, label_path
from surveillance import dataset, live
from surveillance.explain import TZ, window_label

st.set_page_config(page_title="Market surveillance", layout="wide")


def _to_time(ms: pd.Series) -> pd.Series:
    return pd.to_datetime(ms, unit="ms", utc=True).dt.tz_convert(TZ)


def _alerts_table(alerts: list[dict]) -> pd.DataFrame:
    if not alerts:
        return pd.DataFrame(columns=["window", "account", "score", "summary"])
    df = pd.DataFrame(alerts)
    df["window"] = df["windowStart"].map(window_label)
    return df.rename(columns={"accountId": "account"})


def _show_alert_details(df: pd.DataFrame, limit: int = 30) -> None:
    for _, a in df.sort_values("score", ascending=False).head(limit).iterrows():
        title = f"{a['window']} · account {a['account']} · score {a['score']:.2f}"
        if "truth" in a and isinstance(a["truth"], str):
            title += f" · truth: {a['truth']}"
        with st.expander(title):
            st.write(a["summary"])
            st.dataframe(pd.DataFrame(a["reasons"])[["text", "feature", "value", "shap"]], hide_index=True)


# ---------------------------------------------------------------------- replay

@st.cache_data(show_spinner="Scoring the day with the frozen model…")
def _replay(day: int) -> tuple[pd.DataFrame, list[dict]]:
    events = pq.read_table(events_path(dataset.DATA / "raw", day)).to_pylist()
    trades = pd.DataFrame([e for e in events if e["type"] == "TradeExecuted"])[["timestamp", "price", "quantity"]]
    return trades, live.score_events(events)


@st.cache_data
def _truth(symbol: str) -> pd.DataFrame:
    eps = pq.read_table(label_path(dataset.DATA, "episodes", symbol)).to_pandas()
    rows = []
    for ep in eps.itertuples():
        for acc in ep.account_ids:
            for w in range(ep.start_ts // 300_000, ep.end_ts // 300_000 + 1):
                rows.append({"account": int(acc), "windowStart": w * 300_000, "truth": f"{ep.type}/{ep.variant}"})
    return pd.DataFrame(rows).drop_duplicates(["account", "windowStart"])


def replay_page() -> None:
    days = dataset.manifest_days()
    labels = {f"{d['symbol']} ({d['split']})": d for d in days}
    choice = st.sidebar.selectbox("Day", list(labels), index=len(labels) - 1)
    d = labels[choice]
    show_truth = st.sidebar.checkbox("Show ground truth (evaluation only)", value=False)
    trades, alerts = _replay(d["day"])
    st.subheader(f"{d['symbol']} — replay from data/raw")
    price = trades.assign(time=_to_time(trades["timestamp"]), price=trades["price"] / 100).set_index("time")["price"]
    st.line_chart(price, height=260)
    df = _alerts_table(alerts)
    if show_truth and len(df):
        df = df.merge(_truth(d["symbol"]), on=["account", "windowStart"], how="left")
        df["truth"] = df["truth"].fillna("normal (false positive)")
    c1, c2, c3 = st.columns(3)
    c1.metric("alerts", len(df))
    c2.metric("accounts flagged", df["account"].nunique() if len(df) else 0)
    if show_truth and len(df):
        c3.metric("alerts on a real episode", int((df["truth"] != "normal (false positive)").sum()))
    cols = ["window", "account", "score", "summary"] + (["truth"] if show_truth and len(df) else [])
    st.dataframe(df[cols] if len(df) else df, hide_index=True, use_container_width=True)
    _show_alert_details(df)


# ---------------------------------------------------------------------- live

class _LiveFeed:
    """Background Kafka reader: keeps recent trades and alerts in memory for the page to draw."""

    def __init__(self, bootstrap: str):
        from confluent_kafka import Consumer, TopicPartition
        self.trades: dict[str, deque] = {}
        self.alerts: deque = deque(maxlen=2000)
        self.lock = threading.Lock()
        # direct assignment, no consumer group (see live.run): start at the current end of both topics
        self._consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"panel-{uuid.uuid4().hex[:8]}",
                                   "enable.auto.commit": False})
        assignment = []
        for topic in (live.EVENTS_TOPIC, live.ALERTS_TOPIC):
            for p in self._consumer.list_topics(topic, timeout=10).topics[topic].partitions:
                _, high = self._consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                assignment.append(TopicPartition(topic, p, high))
        self._consumer.assign(assignment)
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self) -> None:
        while True:
            for m in self._consumer.consume(500, timeout=0.5):
                if m.error():
                    continue
                v = json.loads(m.value())
                with self.lock:
                    if m.topic() == live.ALERTS_TOPIC:
                        self.alerts.append(v)
                    elif v.get("type") == "TradeExecuted":
                        self.trades.setdefault(v["symbol"], deque(maxlen=20_000)).append((v["timestamp"], v["price"]))


@st.cache_resource
def _feed(bootstrap: str) -> _LiveFeed:
    return _LiveFeed(bootstrap)


def live_page() -> None:
    bootstrap = st.sidebar.text_input("Kafka", "localhost:9092")
    feed = _feed(bootstrap)

    @st.fragment(run_every=2)
    def _draw():
        with feed.lock:
            symbols = sorted(feed.trades)
            alerts = list(feed.alerts)
            trades = {s: list(q) for s, q in feed.trades.items()}
        if not symbols:
            st.info("Waiting for trades on engine-events… (start a simulation, e.g. `uv run marketsim run <config>`)")
            return
        sym = st.selectbox("Symbol", symbols, index=len(symbols) - 1, key="live_symbol")
        t = pd.DataFrame(trades[sym], columns=["timestamp", "price"])
        st.line_chart(t.assign(time=_to_time(t["timestamp"]), price=t["price"] / 100).set_index("time")["price"],
                      height=260)
        df = _alerts_table([a for a in alerts if a["symbol"] == sym])
        st.metric("alerts", len(df))
        st.dataframe(df[["window", "account", "score", "summary"]] if len(df) else df, hide_index=True,
                     use_container_width=True)
        if len(df):
            _show_alert_details(df, limit=10)
    _draw()


st.title("Market surveillance")
mode = st.sidebar.radio("Mode", ["Replay (files)", "Live (Kafka)"])
if mode.startswith("Replay"):
    replay_page()
else:
    live_page()
