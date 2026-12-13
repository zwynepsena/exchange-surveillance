"""
Book view: rebuilds a symbol's order book ONLY from engine-events (SIMULATION.md §1, decision 5).

The simulator's traders (marketsim) see the market through it, and the detector's feature extraction
(surveillance) uses the same module, so "the book at the moment an order was placed" is computed the same way on
both sides. The simulation's internal state
(trader type, reference price, intent) is never accessed here.

Rules:
  OrderAccepted  → learn the orderId's account (OrderRested carries no account)
  OrderRested    → the order is added to the book
  TradeExecuted  → the maker's remainder goes down; at zero it leaves the book
  OrderCancelled → the order leaves the book if it is there (USER_REQUESTED; for other reasons it never rested)
"""
from __future__ import annotations

import bisect
from collections import deque
from dataclasses import dataclass

from .protocol import BUY, SELL


@dataclass(slots=True)
class RestingOrder:
    order_id: int
    account_id: int
    side: str
    price: int
    remaining: int
    ts: int          # when it entered the book (OrderRested time)


@dataclass(slots=True, frozen=True)
class Trade:
    ts: int
    price: int
    quantity: int
    taker_side: str


class BookView:
    def __init__(self, symbol: str, trade_history: int = 500):
        self.symbol = symbol
        self._account_of: dict[int, int] = {}
        self._orders: dict[int, RestingOrder] = {}
        self._by_account: dict[int, dict[int, RestingOrder]] = {}
        self._level_qty: dict[str, dict[int, int]] = {BUY: {}, SELL: {}}
        self._prices: dict[str, list[int]] = {BUY: [], SELL: []}   # ascending
        self.trades: deque[Trade] = deque(maxlen=trade_history)
        self.last_trade_price: int | None = None

    # ------------------------------------------------------------------ events

    def apply(self, e: dict) -> None:
        if e["symbol"] != self.symbol:
            raise ValueError(f"This view is for {self.symbol}, the event is for {e['symbol']}")
        t = e["type"]
        if t == "OrderAccepted":
            self._account_of[e["orderId"]] = e["accountId"]
        elif t == "OrderRested":
            oid = e["orderId"]
            self._add(RestingOrder(oid, self._account_of[oid], e["side"], e["price"], e["remainingQuantity"],
                                   e["timestamp"]))
        elif t == "TradeExecuted":
            self._reduce(e["makerOrderId"], e["quantity"])
            self.last_trade_price = e["price"]
            self.trades.append(Trade(e["timestamp"], e["price"], e["quantity"], e["takerSide"]))
        elif t == "OrderCancelled":
            o = self._orders.get(e["orderId"])
            if o is not None:
                self._reduce(o.order_id, o.remaining)

    def _add(self, o: RestingOrder) -> None:
        self._orders[o.order_id] = o
        self._by_account.setdefault(o.account_id, {})[o.order_id] = o
        levels = self._level_qty[o.side]
        if o.price not in levels:
            levels[o.price] = 0
            bisect.insort(self._prices[o.side], o.price)
        levels[o.price] += o.remaining

    def _reduce(self, order_id: int, qty: int) -> None:
        o = self._orders[order_id]
        o.remaining -= qty
        levels = self._level_qty[o.side]
        levels[o.price] -= qty
        if levels[o.price] == 0:
            del levels[o.price]
            prices = self._prices[o.side]
            prices.pop(bisect.bisect_left(prices, o.price))
        if o.remaining == 0:
            del self._orders[order_id]
            del self._by_account[o.account_id][order_id]

    # ------------------------------------------------------------------ queries

    def best(self, side: str) -> int | None:
        prices = self._prices[side]
        if not prices:
            return None
        return prices[-1] if side == BUY else prices[0]

    def best_bid(self) -> int | None:
        return self.best(BUY)

    def best_ask(self) -> int | None:
        return self.best(SELL)

    def spread(self) -> int | None:
        b, a = self.best_bid(), self.best_ask()
        return None if b is None or a is None else a - b

    def mid2(self) -> int | None:
        """2 × mid price (so it stays an integer)."""
        b, a = self.best_bid(), self.best_ask()
        return None if b is None or a is None else a + b

    def depth(self, side: str, levels: int) -> list[tuple[int, int]]:
        """The best `levels` levels: [(price, total quantity), ...], best first."""
        prices = self._prices[side]
        chosen = prices[::-1][:levels] if side == BUY else prices[:levels]
        return [(p, self._level_qty[side][p]) for p in chosen]

    def level_qty(self, side: str, price: int) -> int:
        return self._level_qty[side].get(price, 0)

    def imbalance(self, levels: int = 3) -> float:
        """(bid − ask) / total over the first `levels` levels. 0 if the book is empty."""
        b = sum(q for _, q in self.depth(BUY, levels))
        a = sum(q for _, q in self.depth(SELL, levels))
        return 0.0 if a + b == 0 else (b - a) / (a + b)

    def order(self, order_id: int) -> RestingOrder | None:
        return self._orders.get(order_id)

    def orders_of(self, account_id: int) -> dict[int, RestingOrder]:
        """The account's orders in the book (treat as read-only)."""
        return self._by_account.get(account_id, {})

    def account_of(self, order_id: int) -> int | None:
        return self._account_of.get(order_id)

    def order_count(self) -> int:
        return len(self._orders)
