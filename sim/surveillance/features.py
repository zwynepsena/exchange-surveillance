"""
Per (account, window) features, built ONLY from engine-events (docs/B3-PLAN.md §4).

FeatureBuilder consumes one symbol's events one at a time, in engine order, and emits a row for every account that
had an event of its own in a window, once that window is closed. The same class runs offline over the Parquet files
(B3/B4) and online over the Kafka stream (B5), so training and live scoring see identical features.

Windows are tumbling, aligned to multiples of `window_ms` in event time (the simulated day starts on such a
boundary). A window is closed when an event arrives at or after window end + IMPACT_MS: price-impact features look
IMPACT_MS past an order, so a window waits that long. Context features cover the trailing `context_ms` (current
window included) and use only additive counters, recomputed from the account's last windows.

Never used: account id, clientOrderId, orderId, sequence, or anything from the simulator.
"""
from __future__ import annotations

import math
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field

from marketcore.book_view import BookView
from marketcore.protocol import BUY, MARKET, SELL, opposite

WINDOW_MS = 300_000
CONTEXT_MS = 1_800_000
MINUTE_MS = 60_000
IMPACT_MS = 5_000            # price impact = mid 5 s after a large order minus mid at placement
LARGE_DEPTH_SHARE = 0.5      # "large" order: at least half of the top-3 depth on its side once added
                             # (not the level share: an order opening a new level is always 100% of it)
BULK_CANCEL_MS = 100         # a cancel within 100 ms of the account's previous cancel on the same side
CANCEL_AFTER_FILL_MS = 2_000  # a cancel within 2 s of the account's own fill on the opposite side
DEPTH_LEVELS = 3
EMA_ALPHA = 0.01             # market-wide running mean of log order size

ID_COLUMNS = ("symbol", "account_id", "window_start")


@dataclass(slots=True)
class _Order:
    account: int
    side: str
    qty: int
    accept_ts: int
    large: bool
    filled: int = 0


@dataclass
class _Stats:
    """Counters of one account in one window. Every field except the lists is additive across windows."""
    n_orders: int = 0
    n_market: int = 0
    n_rejected: int = 0
    qty_orders: int = 0
    n_cancels: int = 0
    qty_cancelled: int = 0
    qty_cancelled_buy: int = 0
    qty_cancelled_sell: int = 0
    n_cancel_unfilled: int = 0
    n_bulk_cancel: int = 0
    n_cancel_after_fill: int = 0
    n_stp: int = 0
    n_trades: int = 0
    vol: int = 0
    vol_buy: int = 0
    vol_sell: int = 0
    vol_maker: int = 0
    cp_vol: Counter = field(default_factory=Counter)        # counterparty → volume
    cp_buy_vol: Counter = field(default_factory=Counter)    # counterparty → volume bought from it
    cp_sell_vol: Counter = field(default_factory=Counter)   # counterparty → volume sold to it
    cp_trades: Counter = field(default_factory=Counter)     # counterparty → number of trades
    orders_by_min: Counter = field(default_factory=Counter)
    cancels_by_min: Counter = field(default_factory=Counter)
    max_levels_side: int = 0
    lifetimes: list = field(default_factory=list)
    large_lifetimes: list = field(default_factory=list)
    size_shares: list = field(default_factory=list)
    depth_shares: list = field(default_factory=list)
    rel_sizes: list = field(default_factory=list)
    dists: list = field(default_factory=list)
    impacts: list = field(default_factory=list)


ADDITIVE = ("n_orders", "n_market", "qty_orders", "n_cancels", "qty_cancelled", "qty_cancelled_buy",
            "qty_cancelled_sell", "n_cancel_unfilled", "n_bulk_cancel", "n_cancel_after_fill", "n_stp", "n_trades",
            "vol", "vol_buy", "vol_sell")


def _div(a: float, b: float) -> float:
    return a / b if b else math.nan


def _median(xs: list) -> float:
    if not xs:
        return math.nan
    s = sorted(xs)
    n = len(s)
    return float(s[n // 2]) if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def _herfindahl(c: Counter) -> float:
    total = sum(c.values())
    return sum((v / total) ** 2 for v in c.values()) if total else math.nan


def _asymmetry(s: _Stats) -> float:
    """Share of the (cancelled × traded) volume pairs that sit on OPPOSITE sides. 1 = cancels on one side, trades on the other."""
    canc = s.qty_cancelled_buy + s.qty_cancelled_sell
    if not canc or not s.vol:
        return math.nan
    return (s.qty_cancelled_buy * s.vol_sell + s.qty_cancelled_sell * s.vol_buy) / (canc * s.vol)


def _roundtrip_share(s: _Stats) -> float:
    """Volume both bought from and sold to the same counterparty, as a share of all volume (wash: alternating legs)."""
    both = sum(min(s.cp_buy_vol[c], s.cp_sell_vol[c]) for c in s.cp_buy_vol.keys() & s.cp_sell_vol.keys())
    return _div(2 * both, s.vol)


def _pair_dependence(s: _Stats, volume_of: dict[int, int]) -> float:
    """Largest share of a counterparty's OWN volume that was with this account. A ring partner depends on us; a
    market maker trading with everyone does not."""
    return max((v / volume_of[c] for c, v in s.cp_vol.items() if volume_of.get(c)), default=math.nan)


def _ratio_features(s: _Stats, prefix: str = "") -> dict:
    n_cp = len(s.cp_vol)
    return {
        f"{prefix}cancel_ratio_qty": _div(s.qty_cancelled, s.qty_orders),
        f"{prefix}cancels_per_order": _div(s.n_cancels, s.n_orders),
        f"{prefix}unfilled_cancel_share": _div(s.n_cancel_unfilled, s.n_cancels),
        f"{prefix}bulk_cancel_share": _div(s.n_bulk_cancel, s.n_cancels),
        f"{prefix}cancel_after_fill_share": _div(s.n_cancel_after_fill, s.n_cancels),
        f"{prefix}side_asymmetry": _asymmetry(s),
        f"{prefix}cp_herfindahl": _herfindahl(s.cp_vol),
        f"{prefix}top_cp_share": _div(max(s.cp_vol.values()), s.vol) if s.cp_vol else math.nan,
        f"{prefix}reciprocal_cp_share": _div(len(s.cp_buy_vol.keys() & s.cp_sell_vol.keys()), n_cp),
        f"{prefix}roundtrip_share": _roundtrip_share(s),
        f"{prefix}top_cp_trades": max(s.cp_trades.values(), default=0),
        f"{prefix}net_to_volume": _div(abs(s.vol_buy - s.vol_sell), s.vol),
    }


def window_features(s: _Stats, market: _Stats, context: _Stats, context_windows: int,
                    pair_dependence: float = math.nan, ctx_pair_dependence: float = math.nan) -> dict:
    f = {
        "n_orders": s.n_orders,
        "n_cancels": s.n_cancels,
        "n_trades": s.n_trades,
        "volume": s.vol,
        "order_share": _div(s.n_orders, market.n_orders),
        "cancel_share": _div(s.n_cancels, market.n_cancels),
        "volume_share": _div(s.vol, market.vol),
        "market_order_share": _div(s.n_market, s.n_orders),
        "maker_share": _div(s.vol_maker, s.vol),
        "n_counterparties": len(s.cp_vol),
        "stp_cancels": s.n_stp,
        "rejected": s.n_rejected,
        "lifetime_median_s": _median(s.lifetimes) / 1000,
        "lifetime_min_s": min(s.lifetimes) / 1000 if s.lifetimes else math.nan,
        "large_lifetime_median_s": _median(s.large_lifetimes) / 1000,
        "level_share_median": _median(s.size_shares),
        "level_share_max": max(s.size_shares) if s.size_shares else math.nan,
        "depth_share_max": max(s.depth_shares) if s.depth_shares else math.nan,
        "rel_size_median": _median(s.rel_sizes),
        "rel_size_max": max(s.rel_sizes) if s.rel_sizes else math.nan,
        "dist_best_median": _median(s.dists),
        "behind_best_share": _div(sum(1 for d in s.dists if d > 0), len(s.dists)),
        "max_levels_one_side": s.max_levels_side,
        "impact_median": _median(s.impacts),
        "impact_max": max(s.impacts) if s.impacts else math.nan,
        "max_orders_1m": max(s.orders_by_min.values(), default=0),
        "max_cancels_1m": max(s.cancels_by_min.values(), default=0),
    }
    f.update(_ratio_features(s))
    f.update({"pair_dependence": pair_dependence, "ctx_pair_dependence": ctx_pair_dependence})
    f.update({"ctx_n_orders": context.n_orders, "ctx_volume": context.vol, "ctx_active_windows": context_windows})
    f.update(_ratio_features(context, "ctx_"))
    return f


FEATURE_COLUMNS = tuple(window_features(_Stats(), _Stats(), _Stats(), 0).keys())


def _merge(dst: _Stats, src: _Stats) -> None:
    for name in ADDITIVE:
        setattr(dst, name, getattr(dst, name) + getattr(src, name))
    dst.cp_vol.update(src.cp_vol)
    dst.cp_buy_vol.update(src.cp_buy_vol)
    dst.cp_sell_vol.update(src.cp_sell_vol)
    dst.cp_trades.update(src.cp_trades)


class FeatureBuilder:
    def __init__(self, symbol: str, window_ms: int = WINDOW_MS, context_ms: int = CONTEXT_MS):
        if context_ms % window_ms:
            raise ValueError("context_ms must be a multiple of window_ms")
        self.symbol = symbol
        self.window_ms = window_ms
        self.context_windows = context_ms // window_ms
        self.book = BookView(symbol, trade_history=1)
        self._orders: dict[int, _Order] = {}
        self._windows: dict[int, dict[int, _Stats]] = {}      # window index → account → stats
        self._market: dict[int, _Stats] = {}
        self._history: dict[int, deque] = defaultdict(deque)  # account → [(window index, stats)]
        self._pending_impact: deque = deque()                 # (due ts, window, account, sign, mid2 at placement)
        self._last_cancel: dict[tuple[int, str], int] = {}
        self._last_fill: dict[tuple[int, str], int] = {}
        self._ema_log_qty: float | None = None
        self._now = -1

    # ------------------------------------------------------------------ input

    def feed(self, e: dict) -> list[dict]:
        """Applies one event; returns the rows of any windows this event closed."""
        ts = e["timestamp"]
        if ts < self._now:
            raise ValueError(f"{self.symbol}: events out of time order ({ts} < {self._now})")
        self._now = ts
        self._resolve_impacts(ts)
        out = self._close_until(ts)
        handler = _HANDLERS.get(e["type"])
        if handler is not None:
            handler(self, e)
        self.book.apply(e)
        if e["type"] == "OrderRested":
            self._track_levels(e)
        return out

    def finish(self) -> list[dict]:
        """End of stream: resolves pending impacts with the last mid and closes every open window."""
        self._resolve_impacts(math.inf)
        out = []
        for w in sorted(self._windows):
            out += self._close(w)
        return out

    # ------------------------------------------------------------------ helpers

    def _win(self, ts: int) -> int:
        return ts // self.window_ms

    def _stats(self, account: int, ts: int) -> _Stats:
        w = self._win(ts)
        return self._windows.setdefault(w, {}).setdefault(account, _Stats())

    def _mkt(self, ts: int) -> _Stats:
        return self._market.setdefault(self._win(ts), _Stats())

    def _resolve_impacts(self, ts: float) -> None:
        mid2 = self.book.mid2()
        while self._pending_impact and self._pending_impact[0][0] <= ts:
            _, w, acc, sign, before = self._pending_impact.popleft()
            if mid2 is not None and before is not None:
                self._windows[w][acc].impacts.append(sign * (mid2 - before) / 2)

    def _close_until(self, ts: int) -> list[dict]:
        out = []
        while self._windows:
            w = min(self._windows)
            if ts < (w + 1) * self.window_ms + IMPACT_MS:
                break
            out += self._close(w)
        return out

    def _close(self, w: int) -> list[dict]:
        accounts = self._windows.pop(w)
        market = self._market.pop(w, _Stats())
        contexts = {}
        for acc in sorted(accounts):
            hist = self._history[acc]
            hist.append((w, accounts[acc]))
            contexts[acc] = self._context(acc, w)
        # counterparties' volumes (window and trailing context), for pair dependence
        win_vol = {acc: s.vol for acc, s in accounts.items()}
        ctx_vol_cache: dict[int, int] = {acc: c.vol for acc, c in contexts.items()}
        rows = []
        for acc in sorted(accounts):
            s, ctx = accounts[acc], contexts[acc]
            for c in ctx.cp_vol:
                if c not in ctx_vol_cache:
                    ctx_vol_cache[c] = self._context(c, w).vol
            row = {"symbol": self.symbol, "account_id": acc, "window_start": w * self.window_ms}
            row.update(window_features(s, market, ctx, len(self._history[acc]),
                                       _pair_dependence(s, win_vol), _pair_dependence(ctx, ctx_vol_cache)))
            rows.append(row)
        return rows

    def _context(self, acc: int, w: int) -> _Stats:
        hist = self._history[acc]
        while hist and hist[0][0] <= w - self.context_windows:
            hist.popleft()
        ctx = _Stats()
        for _, h in hist:
            _merge(ctx, h)
        return ctx

    def _track_levels(self, e: dict) -> None:
        acc = self.book.account_of(e["orderId"])
        side = e["side"]
        levels = {o.price for o in self.book.orders_of(acc).values() if o.side == side}
        s = self._stats(acc, e["timestamp"])
        s.max_levels_side = max(s.max_levels_side, len(levels))

    # ------------------------------------------------------------------ events (called BEFORE the book applies them)

    def _on_accepted(self, e: dict) -> None:
        ts, acc, side, qty = e["timestamp"], e["accountId"], e["side"], e["quantity"]
        s = self._stats(acc, ts)
        m = self._mkt(ts)
        s.n_orders += 1
        m.n_orders += 1
        s.qty_orders += qty
        minute = (ts % self.window_ms) // MINUTE_MS
        s.orders_by_min[minute] += 1

        log_q = math.log(qty)
        if self._ema_log_qty is None:
            self._ema_log_qty = log_q
        s.rel_sizes.append(qty / math.exp(self._ema_log_qty))
        self._ema_log_qty += EMA_ALPHA * (log_q - self._ema_log_qty)

        large = False
        if e["orderType"] == MARKET:
            s.n_market += 1
        else:
            price = e["price"]
            level = self.book.level_qty(side, price)
            size_share = qty / (level + qty)
            s.size_shares.append(size_share)
            depth = sum(q for _, q in self.book.depth(side, DEPTH_LEVELS))
            depth_share = qty / (depth + qty)
            s.depth_shares.append(depth_share)
            large = depth_share >= LARGE_DEPTH_SHARE
            best = self.book.best(side)
            if best is not None:
                s.dists.append(best - price if side == BUY else price - best)
            if large:
                w = self._win(ts)
                sign = 1 if side == BUY else -1
                self._pending_impact.append((ts + IMPACT_MS, w, acc, sign, self.book.mid2()))
        self._orders[e["orderId"]] = _Order(acc, side, qty, ts, large)

    def _on_rejected(self, e: dict) -> None:
        self._stats(e["accountId"], e["timestamp"]).n_rejected += 1

    def _on_trade(self, e: dict) -> None:
        ts, q = e["timestamp"], e["quantity"]
        maker, taker = e["makerAccountId"], e["takerAccountId"]
        taker_side = e["takerSide"]
        self._mkt(ts).vol += q
        for oid in (e["makerOrderId"], e["takerOrderId"]):
            o = self._orders.get(oid)
            if o is not None:
                o.filled += q
                if o.filled >= o.qty:          # fully filled: it can never be cancelled, forget it
                    del self._orders[oid]
        for acc, other, side, is_maker in ((taker, maker, taker_side, False), (maker, taker, opposite(taker_side), True)):
            s = self._stats(acc, ts)
            s.n_trades += 1
            s.vol += q
            if side == BUY:
                s.vol_buy += q
                s.cp_buy_vol[other] += q
            else:
                s.vol_sell += q
                s.cp_sell_vol[other] += q
            if is_maker:
                s.vol_maker += q
            s.cp_vol[other] += q
            s.cp_trades[other] += 1
            self._last_fill[(acc, side)] = ts

    def _on_cancelled(self, e: dict) -> None:
        ts, oid, reason = e["timestamp"], e["orderId"], e["reason"]
        o = self._orders.pop(oid, None)
        if o is None:
            return
        s = self._stats(o.account, ts)
        if reason == "SELF_TRADE_PREVENTION":
            s.n_stp += 1
            return
        if reason != "USER_REQUESTED":
            return
        q = e["cancelledQuantity"]
        s.n_cancels += 1
        self._mkt(ts).n_cancels += 1
        s.qty_cancelled += q
        if o.side == BUY:
            s.qty_cancelled_buy += q
        else:
            s.qty_cancelled_sell += q
        s.cancels_by_min[(ts % self.window_ms) // MINUTE_MS] += 1
        if o.filled == 0:
            s.n_cancel_unfilled += 1
        life = ts - o.accept_ts
        s.lifetimes.append(life)
        if o.large:
            s.large_lifetimes.append(life)
        key = (o.account, o.side)
        prev = self._last_cancel.get(key)
        if prev is not None and ts - prev <= BULK_CANCEL_MS:
            s.n_bulk_cancel += 1
        self._last_cancel[key] = ts
        fill = self._last_fill.get((o.account, opposite(o.side)))
        if fill is not None and ts - fill <= CANCEL_AFTER_FILL_MS:
            s.n_cancel_after_fill += 1



_HANDLERS = {
    "OrderAccepted": FeatureBuilder._on_accepted,
    "OrderRejected": FeatureBuilder._on_rejected,
    "TradeExecuted": FeatureBuilder._on_trade,
    "OrderCancelled": FeatureBuilder._on_cancelled,
}


def build_features(events, window_ms: int = WINDOW_MS, context_ms: int = CONTEXT_MS) -> list[dict]:
    """Batch helper: all rows for one symbol's events (an iterable of dicts in engine order)."""
    builders: dict[str, FeatureBuilder] = {}
    rows: list[dict] = []
    for e in events:
        b = builders.get(e["symbol"])
        if b is None:
            b = builders[e["symbol"]] = FeatureBuilder(e["symbol"], window_ms, context_ms)
        rows += b.feed(e)
    for b in builders.values():
        rows += b.finish()
    return rows
