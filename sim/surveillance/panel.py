"""
B5 panel (Streamlit): price, alerts and their explanations.

  uv run surveillance panel            # then open http://localhost:8501

Modes:
  * Replay: scores one day from data/raw with the frozen model, the same code the live detector runs. Ground-truth
    labels can be shown next to the alerts; they are read from the label files for evaluation only and never reach
    the detector.
  * Live: follows the engine-events and alerts topics (start `surveillance live` and a simulation first).
  * Trade (demo): manual order entry on a non-simulated symbol through the Kafka `orders` topic, with the live order
    book and engine events for that symbol (surveillance.trading).

Replay layout: metrics, the price chart, the alert lane, the selected alert's explanation, then the alerts
table. The alert lane uses the price chart's time axis, with one row per account and one mark per
alerted 5-minute window. With ground truth on, the marks are coloured: correct alert, false alarm, or missed episode
window. Selecting an alert (or an account) shades only that account's windows on the price chart, in the same
colours, and draws its orders, cancels and trades.
"""
from __future__ import annotations

import json
import threading
import uuid
from collections import deque

import altair as alt
import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

from marketcore.rawdata import events_path, label_path
from surveillance import dataset, live, trading
from surveillance.explain import TZ, window_label
from surveillance.features import WINDOW_MS, build_features

st.set_page_config(page_title="Market surveillance", layout="wide")

TICK_TRY = 0.01                     # 1 tick = 0.01 TRY (SIMULATION.md §1)
STATUS_COLORS = {"correct alert": "#1b9e77", "false alarm": "#d95f02", "missed episode": "#7570b3",
                 "alert": "#d95f02"}
MARK_COLORS = {"buy order": "#1f77b4", "sell order": "#d62728", "cancel": "#9e9e9e", "trade": "#ffb300"}


def _local(ms) -> pd.Series:
    """Epoch ms → naive Istanbul wall-clock time (Vega shows naive times as they are, whatever the browser's zone)."""
    return pd.to_datetime(pd.Series(ms), unit="ms", utc=True).dt.tz_convert(TZ).dt.tz_localize(None)


# ---------------------------------------------------------------------- charts

PRICE_COLOR = "#4fc3f7"            # light blue: readable on Streamlit's dark and light themes
# The price chart and the alert lane are two separate charts (Streamlit does not stretch a vconcat that contains a
# layered chart to the container: it overflows). They line up because both get the same time domain, the same
# fixed y-axis width, and no legend at the side.
Y_AXIS_WIDTH = 64
LANE_ROW_PX = 22


def _x(domain, title=None):
    return alt.X("time:T", title=title, axis=alt.Axis(format="%H:%M"),
                 scale=alt.Scale(domain=list(domain)) if domain is not None else alt.Undefined)


def _time_domain(price: pd.DataFrame, lane: pd.DataFrame | None = None):
    times = [price["time"].min(), price["time"].max()]
    if lane is not None and len(lane):
        times += [lane["start"].min(), lane["end"].max()]
    return [pd.Timestamp(min(times)).isoformat(), pd.Timestamp(max(times)).isoformat()]


def price_chart(price: pd.DataFrame, bands: pd.DataFrame, marks: pd.DataFrame | None, domain=None,
                height: int = 300):
    """price: time, price_try. bands (the selected account's alerted windows): start, end, status, tooltip.
    marks: time, price_try, kind, detail. domain: [start, end] of the time axis (shared with the alert lane)."""
    lo, hi = price["price_try"].min(), price["price_try"].max()
    pad = max((hi - lo) * 0.05, 0.05)
    if marks is not None and len(marks):
        lo, hi = min(lo, marks["price_try"].min()), max(hi, marks["price_try"].max())
    y = alt.Y("price_try:Q", title="price (TRY)", scale=alt.Scale(domain=[lo - pad, hi + pad], zero=False),
              axis=alt.Axis(minExtent=Y_AXIS_WIDTH, maxExtent=Y_AXIS_WIDTH))
    layers = []
    if len(bands):
        b = bands.rename(columns={"start": "time"})
        status = [s for s in STATUS_COLORS if s in set(b["status"])]
        layers.append(alt.Chart(b).mark_rect(opacity=0.28).encode(
            x=_x(domain), x2="end:T",
            color=alt.Color("status:N", title="selected account's windows",
                            legend=alt.Legend(orient="top", direction="horizontal"),
                            scale=alt.Scale(domain=status, range=[STATUS_COLORS[s] for s in status])),
            tooltip=[alt.Tooltip("tooltip:N", title="window")]))
    layers.append(alt.Chart(price).mark_line(color=PRICE_COLOR, strokeWidth=1.6).encode(
        x=_x(domain), y=y,
        tooltip=[alt.Tooltip("time:T", format="%H:%M:%S"), alt.Tooltip("price_try:Q", format=".2f")]))
    if marks is not None and len(marks):
        layers.append(alt.Chart(marks).mark_point(filled=True, size=45, opacity=0.85).encode(
            x=_x(domain), y="price_try:Q",
            fill=alt.Fill("kind:N", title="selected account",
                          legend=alt.Legend(orient="top", direction="horizontal"),
                          scale=alt.Scale(domain=list(MARK_COLORS), range=list(MARK_COLORS.values()))),
            shape=alt.Shape("kind:N", title="selected account",
                            legend=alt.Legend(orient="top", direction="horizontal"),
                            scale=alt.Scale(domain=list(MARK_COLORS),
                                            range=["triangle-up", "triangle-down", "cross", "circle"])),
            tooltip=["kind", alt.Tooltip("time:T", format="%H:%M:%S"), alt.Tooltip("price_try:Q", format=".2f"),
                     "detail"]))
    return alt.layer(*layers).resolve_scale(color="independent").properties(height=height)


def alert_lane(lane: pd.DataFrame, selected: int | None, domain=None):
    """lane: account, start, end, status, score. One row per account, LANE_ROW_PX high, so every row is labelled."""
    order = (lane.groupby("account")["start"].min().sort_values().index.astype(str).tolist())
    status = [s for s in STATUS_COLORS if s in set(lane["status"])]
    base = alt.Chart(lane.rename(columns={"start": "time"}).assign(
        account=lane["account"].astype(str), sel=lane["account"].eq(selected) if selected is not None else False))
    rects = base.mark_rect(height=LANE_ROW_PX - 8).encode(
        x=_x(domain, "time (Istanbul)"), x2="end:T",
        y=alt.Y("account:N", sort=order, title="account",
                axis=alt.Axis(labelFontSize=10, labelOverlap=False, minExtent=Y_AXIS_WIDTH,
                              maxExtent=Y_AXIS_WIDTH)),
        color=alt.Color("status:N", title="alerted window",
                        legend=alt.Legend(orient="top", direction="horizontal"),
                        scale=alt.Scale(domain=status, range=[STATUS_COLORS[s] for s in status])),
        stroke=alt.condition("datum.sel", alt.value("white"), alt.value(None)),
        strokeWidth=alt.value(1.5),
        tooltip=["account", "status", alt.Tooltip("time:T", format="%H:%M", title="window start"),
                 alt.Tooltip("score:Q", format=".2f")])
    return rects.properties(height=alt.Step(LANE_ROW_PX))      # a fixed row step, whatever the account count


# ---------------------------------------------------------------------- replay data

@st.cache_data(show_spinner="Scoring the day with the frozen model…")
def _replay(day: int) -> dict:
    events = pq.read_table(events_path(dataset.DATA / "raw", day)).to_pylist()
    ev = pd.DataFrame(events)
    trades = ev[ev["type"] == "TradeExecuted"][["timestamp", "price", "quantity", "makerAccountId",
                                                "takerAccountId", "takerSide"]]
    orders = ev[ev["type"] == "OrderAccepted"][["timestamp", "orderId", "accountId", "side", "orderType", "price",
                                               "quantity"]]
    cancels = ev[(ev["type"] == "OrderCancelled") & (ev["reason"] == "USER_REQUESTED")][
        ["timestamp", "orderId", "cancelledQuantity"]].merge(
        orders[["orderId", "accountId", "side", "price"]], on="orderId", how="left")
    # (account, window) pairs with activity: the rows the detector scores (same FeatureBuilder), for missed episodes
    active = {(r["account_id"], r["window_start"]) for r in build_features(events)}
    return {"trades": trades, "orders": orders, "cancels": cancels, "alerts": live.score_events(events),
            "active": active}


@st.cache_data
def _truth(symbol: str) -> pd.DataFrame:
    eps = pq.read_table(label_path(dataset.DATA, "episodes", symbol)).to_pandas()
    rows = []
    for ep in eps.itertuples():
        for acc in ep.account_ids:
            for w in range(ep.start_ts // WINDOW_MS, ep.end_ts // WINDOW_MS + 1):
                rows.append({"account": int(acc), "windowStart": w * WINDOW_MS, "truth": f"{ep.type}/{ep.variant}"})
    return pd.DataFrame(rows).drop_duplicates(["account", "windowStart"])


def _price_series(trades: pd.DataFrame) -> pd.DataFrame:
    """Last trade price per second (keeps the chart light; a day has ~20k trades)."""
    t = trades.assign(sec=trades["timestamp"] // 1000).groupby("sec", as_index=False)["price"].last()
    return pd.DataFrame({"time": _local(t["sec"] * 1000).to_numpy(), "price_try": t["price"].to_numpy() * TICK_TRY})


def _account_marks(data: dict, account: int) -> pd.DataFrame:
    o = data["orders"][(data["orders"]["accountId"] == account) & data["orders"]["price"].notna()]
    o = o[o["orderType"] == "LIMIT"]
    c = data["cancels"][data["cancels"]["accountId"] == account]
    t = data["trades"][(data["trades"]["makerAccountId"] == account) | (data["trades"]["takerAccountId"] == account)]
    parts = [
        pd.DataFrame({"ms": o["timestamp"], "price": o["price"],
                      "kind": o["side"].map({"BUY": "buy order", "SELL": "sell order"}),
                      "detail": "qty " + o["quantity"].astype(int).astype(str)}),
        pd.DataFrame({"ms": c["timestamp"], "price": c["price"], "kind": "cancel",
                      "detail": "cancelled " + c["cancelledQuantity"].astype(int).astype(str)}),
        pd.DataFrame({"ms": t["timestamp"], "price": t["price"], "kind": "trade",
                      "detail": "qty " + t["quantity"].astype(int).astype(str)}),
    ]
    m = pd.concat(parts, ignore_index=True)
    return pd.DataFrame({"time": _local(m["ms"]).to_numpy(), "price_try": m["price"].to_numpy() * TICK_TRY,
                         "kind": m["kind"].to_numpy(), "detail": m["detail"].to_numpy()})


NO_BANDS = pd.DataFrame(columns=["start", "end", "status", "tooltip"])


def _account_bands(lane: pd.DataFrame, account: int | None) -> pd.DataFrame:
    """Only the selected account's windows (alerts, and missed episode windows with ground truth on)."""
    if account is None or not len(lane):
        return NO_BANDS
    w = lane[lane["account"] == account]
    return pd.DataFrame({"start": w["start"].to_numpy(), "end": w["end"].to_numpy(), "status": w["status"].to_numpy(),
                         "tooltip": [f"{s} (score {x:.2f})" if x == x else s for s, x in zip(w["status"], w["score"])]})


def _detail(a: pd.Series) -> None:
    st.markdown(f"**{a['window']} · account {a['account']} · score {a['score']:.2f}**"
                + (f" · truth: {a['truth']}" if isinstance(a.get("truth"), str) else ""))
    st.write(a["summary"])
    st.dataframe(pd.DataFrame(a["reasons"])[["text", "feature", "value", "shap"]], hide_index=True, width="stretch")


def replay_page() -> None:
    days = dataset.manifest_days()
    labels = {f"{d['symbol']} ({d['split']})": d for d in days}
    d = labels[st.sidebar.selectbox("Day", list(labels), index=len(labels) - 1)]
    show_truth = st.sidebar.checkbox("Show ground truth (evaluation only)", value=False)
    data = _replay(d["day"])

    alerts = pd.DataFrame(data["alerts"])
    if len(alerts):
        alerts = alerts.rename(columns={"accountId": "account"})
        alerts["window"] = alerts["windowStart"].map(window_label)
    else:
        alerts = pd.DataFrame(columns=["account", "windowStart", "window", "score", "summary", "reasons"])
    missed = pd.DataFrame(columns=["account", "windowStart", "truth"])
    if show_truth:
        truth = _truth(d["symbol"])
        alerts = alerts.merge(truth, on=["account", "windowStart"], how="left")
        alerts["status"] = alerts["truth"].notna().map({True: "correct alert", False: "false alarm"})
        alerts["truth"] = alerts["truth"].fillna("none (false alarm)")
        positive = truth[[k in data["active"] for k in zip(truth["account"], truth["windowStart"])]]
        hit = set(zip(alerts["account"], alerts["windowStart"]))
        missed = positive[[k not in hit for k in zip(positive["account"], positive["windowStart"])]]
    else:
        alerts["status"] = "alert"

    st.subheader(f"{d['symbol']} — replay from data/raw")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("alerts (account × 5-min window)", len(alerts))
    c2.metric("accounts flagged", alerts["account"].nunique())
    if show_truth:
        c3.metric("correct alerts", int((alerts["status"] == "correct alert").sum()))
        c4.metric("missed episode windows", len(missed))

    # The table is drawn below the chart, but its selection decides what the chart shows: read it from the
    # widget's state (set by the previous run) before drawing anything.
    table = alerts.sort_values(["score", "account", "windowStart"], ascending=[False, True, True],
                               kind="mergesort").reset_index(drop=True)
    table_key = f"alerts_{d['day']}_{show_truth}"   # a new day or truth toggle starts with no selection
    state = st.session_state.get(table_key)
    rows = list(state["selection"]["rows"]) if state is not None else []
    selected = table.iloc[rows[0]] if rows and rows[0] < len(table) else None

    accounts = sorted(set(alerts["account"]) | set(missed["account"]))
    default = accounts.index(int(selected["account"])) + 1 if selected is not None else 0
    account = st.sidebar.selectbox("Show an account's orders on the chart", ["none"] + accounts, index=default)
    account = None if account == "none" else int(account)

    marks = _account_marks(data, account) if account is not None else None
    lane = pd.concat([
        pd.DataFrame({"account": alerts["account"], "ws": alerts["windowStart"], "status": alerts["status"],
                      "score": alerts["score"]}),
        pd.DataFrame({"account": missed["account"], "ws": missed["windowStart"], "status": "missed episode",
                      "score": float("nan")}),
    ], ignore_index=True)
    lane["start"], lane["end"] = _local(lane["ws"]).to_numpy(), _local(lane["ws"] + WINDOW_MS).to_numpy()
    price = _price_series(data["trades"])
    domain = _time_domain(price, lane)
    st.altair_chart(price_chart(price, _account_bands(lane, account), marks, domain), width="stretch")
    if len(lane):
        st.altair_chart(alert_lane(lane.drop(columns="ws"), account, domain), width="stretch")
    st.caption("Lane: one row per account, one mark per alerted 5-minute window"
               + (" (green correct alert, orange false alarm, purple missed episode window)" if show_truth else "")
               + ". Select an alert or an account to shade that account's windows on the price chart and draw "
                 "its orders, cancels and trades.")
    with st.container(border=True):
        if selected is not None:
            _detail(selected)
        else:
            st.markdown("**Explanation**")
            st.caption("Select an alert in the table below to see why it was flagged.")

    st.caption("Alerts, highest score first.")
    cols = ["window", "account", "score"] + (["truth"] if show_truth else []) + ["summary"]
    st.dataframe(table[cols], key=table_key, hide_index=True, width="stretch", height=320, on_select="rerun",
                 selection_mode="single-row",
                 column_config={"score": st.column_config.NumberColumn(format="%.2f"),
                                "summary": st.column_config.TextColumn(width="large")})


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
        a = pd.DataFrame([x for x in alerts if x["symbol"] == sym])
        if len(a):
            a = a.rename(columns={"accountId": "account"})
            a["window"] = a["windowStart"].map(window_label)
        st.altair_chart(price_chart(_price_series(t), NO_BANDS, None), width="stretch")
        st.metric("alerts", len(a))
        if len(a):
            st.dataframe(a.sort_values("windowStart", ascending=False)[["window", "account", "score", "summary"]],
                         hide_index=True, width="stretch",
                         column_config={"summary": st.column_config.TextColumn(width="large")})
            with st.expander("Latest alert in full"):
                _detail(a.sort_values("windowStart").iloc[-1])
    _draw()


# ---------------------------------------------------------------------- trade (manual order entry, demo)

@st.cache_resource(show_spinner="Connecting to Kafka…")
def _market(bootstrap: str) -> trading.DemoMarket:
    return trading.DemoMarket(bootstrap)       # raises KafkaUnavailable; Streamlit does not cache a failure


def _try(ticks) -> str:
    return "" if ticks is None else f"{trading.ticks_to_try(int(ticks)):,.2f}"


def _event_rows(events: list[dict]) -> pd.DataFrame:
    """Engine events (newest first) as readable rows; trades say which side was partly filled and at whose price."""
    accepted, filled, rows = {}, {}, []
    for e in reversed(events):                       # oldest first, to follow each order's remaining quantity
        t = e["type"]
        row = {"time": pd.Timestamp(e["timestamp"], unit="ms", tz="UTC").tz_convert(TZ).strftime("%H:%M:%S.%f")[:-3],
               "event": t, "orderId": e.get("orderId"),
               "account": "" if e.get("accountId") is None else str(e["accountId"]),
               "side": e.get("side", ""), "price (TRY)": _try(e.get("price")), "qty": e.get("quantity"),
               "detail": ""}
        if t == "OrderAccepted":
            accepted[e["orderId"]] = e
            row["event"] = "accepted"
            row["detail"] = f"{e['orderType']} · clientOrderId {e['clientOrderId'][:8]}…"
            if e["orderType"] == "MARKET":
                row["price (TRY)"] = "market"
        elif t == "OrderRested":
            row.update(event="rested", qty=e["remainingQuantity"], detail=f"{e['remainingQuantity']} rests on the book")
        elif t == "TradeExecuted":
            parts = []
            for role, oid in (("maker", e["makerOrderId"]), ("taker", e["takerOrderId"])):
                filled[oid] = filled.get(oid, 0) + e["quantity"]
                total = accepted.get(oid, {}).get("quantity")
                if total is not None:
                    parts.append(f"{role} #{oid} {'filled' if filled[oid] >= total else 'partly filled'} "
                                 f"({filled[oid]}/{total})")
            taker = accepted.get(e["takerOrderId"], {})
            limit = (f"; taker's limit was {_try(taker['price'])}" if taker.get("orderType") == "LIMIT"
                     and taker.get("price") != e["price"] else "")
            row.update(event="trade", orderId=e["takerOrderId"], side=e["takerSide"],
                       account=f"{e['takerAccountId']} ← {e['makerAccountId']}",
                       detail=f"at the maker's price{limit} · " + ", ".join(parts))
        elif t == "OrderCancelled":
            why = {"USER_REQUESTED": "cancelled by the user", "NO_LIQUIDITY": "MARKET remainder: no liquidity left",
                   "SELF_TRADE_PREVENTION": "self-trade prevention: remainder cancelled, the account's own resting "
                                            "order kept"}
            row.update(event="cancelled", qty=e["cancelledQuantity"], detail=why.get(e["reason"], e["reason"]))
        elif t in ("OrderRejected", "CancelRejected"):
            row.update(event="rejected" if t == "OrderRejected" else "cancel rejected", detail=e["reason"])
        rows.append(row)
    df = pd.DataFrame(rows[::-1])
    df["orderId"], df["qty"] = df["orderId"].astype("Int64"), df["qty"].astype("Int64")
    return df


def _book_table(levels: list[tuple[int, int]]) -> pd.DataFrame:
    return pd.DataFrame({"price (TRY)": [_try(p) for p, _ in levels], "qty": [q for _, q in levels]})


def _say(result: dict | None, what: str) -> None:
    if result is None:
        st.warning(f"{what} was written to Kafka, but the engine did not answer within 5 s. Is EngineApp running? "
                   "(`mvn -q compile exec:exec`). The command stays in the journal and is processed when it starts.")
    elif result["type"] in ("OrderRejected", "CancelRejected"):
        st.error(f"{what} rejected by the engine: {result['reason']}")
    else:
        st.success(f"{what}: {result['type']} (orderId {result['orderId']})")


def trade_page() -> None:
    bootstrap = st.sidebar.text_input("Kafka", "localhost:9092")
    st.subheader("Trade — manual orders (demo)")
    st.caption("Orders go to the Kafka `orders` topic with key = symbol, like the simulator's, so they are in the "
               "journal and survive an engine replay. The book and events below are rebuilt from `engine-events`.")
    try:
        market = _market(bootstrap)
    except trading.KafkaUnavailable as e:
        st.error(f"Kafka is not running or not reachable: {e}\n\nStart it with `docker compose up -d`, then reload.")
        return

    symbol = st.text_input("Symbol", trading.DEFAULT_SYMBOL).strip().upper()
    if err := trading.symbol_error(symbol):
        st.error(err)
        return

    form_col, cancel_col = st.columns([3, 2], gap="medium")
    with form_col, st.form("order", border=True):
        st.markdown("**New order**")
        a, b, c = st.columns(3)
        account = a.number_input("Account id", min_value=1, value=1001, step=1)
        side = b.radio("Side", ["BUY", "SELL"], horizontal=True)
        otype = c.radio("Type", ["LIMIT", "MARKET"], horizontal=True)
        p, q = st.columns(2)
        price_text = p.text_input("Price (TRY, LIMIT only)", "100.00")
        qty = q.number_input("Quantity", min_value=1, value=10, step=1)
        sent = st.form_submit_button("Send order", type="primary")
    with cancel_col:
        with st.form("cancel", border=True):
            st.markdown("**Cancel**")
            oid = st.number_input("orderId", min_value=1, value=None, step=1, placeholder="from the events below")
            cancelled = st.form_submit_button("Cancel order")
        last = st.session_state.get("last_order")
        resend = st.button("Resend last order with the same clientOrderId", disabled=last is None,
                           help="Shows the engine's duplicate check: an accepted clientOrderId cannot be reused "
                                "by the same account.")

    ready = market.caught_up() >= 1.0
    if (sent or cancelled or resend) and not ready:
        st.warning("Still reading the engine-events backlog; try again in a moment.")
    elif sent:
        try:
            ticks = trading.price_to_ticks(price_text) if otype == "LIMIT" else 0
        except ValueError as e:
            st.error(str(e))
        else:
            try:
                cid, r = market.submit_order(symbol, int(account), side, otype, ticks, int(qty))
                st.session_state["last_order"] = dict(symbol=symbol, account_id=int(account), side=side,
                                                      order_type=otype, price_ticks=ticks, quantity=int(qty),
                                                      client_order_id=cid)
                _say(r, f"{side} {otype} {int(qty)}" + (f" @ {_try(ticks)} TRY" if otype == "LIMIT" else ""))
            except trading.KafkaUnavailable as e:
                st.error(str(e))
    elif cancelled:
        if oid is None:
            st.error("Enter the orderId to cancel.")
        else:
            try:
                _say(market.submit_cancel(symbol, int(oid)), f"Cancel #{int(oid)}")
            except trading.KafkaUnavailable as e:
                st.error(str(e))
    elif resend and last is not None:
        try:
            _, r = market.submit_order(**last)
            _say(r, f"Resend of clientOrderId {last['client_order_id'][:8]}…")
        except trading.KafkaUnavailable as e:
            st.error(str(e))

    @st.fragment(run_every=1)
    def _live():
        done = market.caught_up()
        if done < 1.0:
            st.progress(done, text=f"Reading the engine-events backlog… {done:.0%}")
        snap = market.snapshot(symbol, levels=10)
        st.markdown(f"**Order book — {symbol}** (top 10 levels)"
                    + (f" · last trade {_try(snap['last'])} TRY" if snap["last"] is not None else ""))
        bid_col, ask_col = st.columns(2)
        bid_col.caption("Bids (best first)")
        bid_col.dataframe(_book_table(snap["bids"]), hide_index=True, width="stretch", height=387)
        ask_col.caption("Asks (best first)")
        ask_col.dataframe(_book_table(snap["asks"]), hide_index=True, width="stretch", height=387)
        st.markdown("**Recent events** (newest first)")
        if snap["events"]:
            st.dataframe(_event_rows(snap["events"]), hide_index=True, width="stretch",
                         height=420, column_config={"detail": st.column_config.TextColumn(width="large")})
        elif done >= 1.0:
            st.info(f"No events for {symbol} yet. Send an order above (the engine must be running).")
    _live()


st.title("Market surveillance")
mode = st.sidebar.radio("Mode", ["Replay (files)", "Live (Kafka)", "Trade (demo)"])
if mode.startswith("Replay"):
    replay_page()
elif mode.startswith("Live"):
    live_page()
else:
    trade_page()
