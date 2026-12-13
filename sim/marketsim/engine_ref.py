"""
A Python reference copy of the Java MatchingEngine. ONLY for tests and fast parameter tuning.

Real data always comes from the Java engine over Kafka. This class lets us generate a day in seconds, without
Kafka or the engine running, to tune the simulation's parameters. The Kafka test (tests/test_kafka.py) checks
that both engines produce the same events for the same commands; if they differ, this copy is wrong.

Rules (same as Java): price-time priority, trade price = the maker's price, validation order
quantity → price → duplicate clientOrderId, a rejected order uses an orderId but no sequence number,
on a self-trade the trades so far stand and the taker's remainder is cancelled.
"""
from __future__ import annotations

import bisect
from collections import deque

from .messages import BUY, LIMIT, MARKET, SELL, VERSION, opposite


class _Order:
    __slots__ = ("order_id", "account_id", "side", "order_type", "price", "remaining")

    def __init__(self, order_id, account_id, side, order_type, price, remaining):
        self.order_id = order_id
        self.account_id = account_id
        self.side = side
        self.order_type = order_type
        self.price = price
        self.remaining = remaining


class ReferenceEngine:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self._next_order_id = 1
        self._next_trade_id = 1
        self._next_sequence = 1
        self._seen: set[tuple[int, str]] = set()
        self._levels: dict[str, dict[int, deque]] = {BUY: {}, SELL: {}}
        self._prices: dict[str, list[int]] = {BUY: [], SELL: []}   # ascending
        self._resting: dict[int, _Order] = {}

    # ------------------------------------------------------------------ event helpers

    def _event(self, etype: str, ts: int, **fields) -> dict:
        e = {"v": VERSION, "type": etype, "symbol": self.symbol, "timestamp": ts}
        e.update(fields)
        return e

    # ------------------------------------------------------------------ book

    def _best_price(self, side: str):
        prices = self._prices[side]
        if not prices:
            return None
        return prices[-1] if side == BUY else prices[0]

    def _add(self, o: _Order) -> None:
        level = self._levels[o.side].get(o.price)
        if level is None:
            level = self._levels[o.side][o.price] = deque()
            bisect.insort(self._prices[o.side], o.price)
        level.append(o)
        self._resting[o.order_id] = o

    def _drop_level_if_empty(self, side: str, price: int) -> None:
        if not self._levels[side][price]:
            del self._levels[side][price]
            prices = self._prices[side]
            prices.pop(bisect.bisect_left(prices, price))

    # ------------------------------------------------------------------ commands

    def handle(self, cmd: dict) -> list[dict]:
        if cmd["type"] == "NewOrder":
            return self.submit(cmd)
        if cmd["type"] == "Cancel":
            return self.cancel(cmd)
        raise ValueError(cmd)

    def submit(self, cmd: dict) -> list[dict]:
        ts = cmd["timestamp"]
        order_id = self._next_order_id
        self._next_order_id += 1
        account, cid, qty = cmd["accountId"], cmd["clientOrderId"], cmd["quantity"]

        def reject(reason):
            return [self._event("OrderRejected", ts, orderId=order_id, accountId=account, clientOrderId=cid,
                                reason=reason)]

        if qty <= 0:
            return reject("INVALID_QUANTITY")
        if cmd["orderType"] == LIMIT and cmd["price"] <= 0:
            return reject("INVALID_PRICE")
        if (account, cid) in self._seen:
            return reject("DUPLICATE_CLIENT_ORDER_ID")

        self._seen.add((account, cid))
        price = 0 if cmd["orderType"] == MARKET else cmd["price"]
        taker = _Order(order_id, account, cmd["side"], cmd["orderType"], price, qty)
        events = [self._event("OrderAccepted", ts, orderId=order_id, accountId=account, clientOrderId=cid,
                              side=taker.side, orderType=taker.order_type, price=price, quantity=qty,
                              sequence=self._next_sequence)]
        self._next_sequence += 1

        stopped = self._match(taker, ts, events)
        if taker.remaining > 0:
            if stopped:
                events.append(self._event("OrderCancelled", ts, orderId=order_id,
                                          cancelledQuantity=taker.remaining, reason="SELF_TRADE_PREVENTION"))
            elif taker.order_type == LIMIT:
                self._add(taker)
                events.append(self._event("OrderRested", ts, orderId=order_id, side=taker.side, price=price,
                                          remainingQuantity=taker.remaining))
            else:
                events.append(self._event("OrderCancelled", ts, orderId=order_id,
                                          cancelledQuantity=taker.remaining, reason="NO_LIQUIDITY"))
        return events

    def _match(self, taker: _Order, ts: int, events: list) -> bool:
        opp = opposite(taker.side)
        while taker.remaining > 0:
            best = self._best_price(opp)
            if best is None:
                return False
            if taker.order_type == LIMIT:
                crosses = taker.price >= best if taker.side == BUY else taker.price <= best
                if not crosses:
                    return False
            level = self._levels[opp][best]
            maker = level[0]
            if maker.account_id == taker.account_id:
                return True
            q = min(taker.remaining, maker.remaining)
            maker.remaining -= q
            taker.remaining -= q
            events.append(self._event("TradeExecuted", ts, tradeId=self._next_trade_id,
                                      makerOrderId=maker.order_id, takerOrderId=taker.order_id,
                                      makerAccountId=maker.account_id, takerAccountId=taker.account_id,
                                      takerSide=taker.side, price=maker.price, quantity=q))
            self._next_trade_id += 1
            if maker.remaining == 0:
                level.popleft()
                del self._resting[maker.order_id]
                self._drop_level_if_empty(opp, best)
        return False

    def cancel(self, cmd: dict) -> list[dict]:
        ts, order_id = cmd["timestamp"], cmd["orderId"]
        o = self._resting.pop(order_id, None)
        if o is None:
            return [self._event("CancelRejected", ts, orderId=order_id, reason="UNKNOWN_ORDER")]
        self._levels[o.side][o.price].remove(o)
        self._drop_level_if_empty(o.side, o.price)
        return [self._event("OrderCancelled", ts, orderId=order_id, cancelledQuantity=o.remaining,
                            reason="USER_REQUESTED")]
