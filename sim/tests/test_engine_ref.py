"""Python reference engine: the core of the Java contract tests. Exact equality with Java: test_kafka.py."""
from marketsim.engine_ref import ReferenceEngine
from marketsim.messages import BUY, LIMIT, MARKET, SELL, cancel, new_order

S = "SIM-T"


def lim(ts, acc, cid, side, price, qty):
    return new_order(S, ts, acc, cid, side, LIMIT, price, qty)


def types(events):
    return [e["type"] for e in events]


def test_price_time_priority_and_maker_price():
    e = ReferenceEngine(S)
    e.handle(lim(1, 1, "a", SELL, 101, 5))
    e.handle(lim(2, 2, "b", SELL, 100, 5))
    e.handle(lim(3, 3, "c", SELL, 100, 5))
    ev = e.handle(lim(4, 4, "d", BUY, 102, 12))
    trades = [x for x in ev if x["type"] == "TradeExecuted"]
    assert [(t["makerOrderId"], t["price"], t["quantity"]) for t in trades] == [(2, 100, 5), (3, 100, 5), (1, 101, 2)]
    assert types(ev)[-1] == "TradeExecuted"          # fully filled: no OrderRested


def test_self_trade_prevention_keeps_earlier_fills_and_cancels_rest():
    e = ReferenceEngine(S)
    e.handle(lim(1, 2, "a", SELL, 100, 3))
    e.handle(lim(2, 1, "b", SELL, 100, 3))
    ev = e.handle(lim(3, 1, "c", BUY, 100, 10))
    assert types(ev) == ["OrderAccepted", "TradeExecuted", "OrderCancelled"]
    assert ev[-1]["reason"] == "SELF_TRADE_PREVENTION" and ev[-1]["cancelledQuantity"] == 7


def test_rejects_consume_order_id_but_not_client_order_id():
    e = ReferenceEngine(S)
    r = e.handle(lim(1, 1, "x", BUY, 100, 0))
    assert r[0]["reason"] == "INVALID_QUANTITY" and r[0]["orderId"] == 1
    ok = e.handle(lim(2, 1, "x", BUY, 100, 1))
    assert ok[0]["type"] == "OrderAccepted" and ok[0]["orderId"] == 2 and ok[0]["sequence"] == 1
    dup = e.handle(lim(3, 1, "x", BUY, 100, 1))
    assert dup[0]["reason"] == "DUPLICATE_CLIENT_ORDER_ID"


def test_market_without_liquidity_and_cancel():
    e = ReferenceEngine(S)
    ev = e.handle(new_order(S, 1, 1, "m", BUY, MARKET, 0, 4))
    assert types(ev) == ["OrderAccepted", "OrderCancelled"] and ev[-1]["reason"] == "NO_LIQUIDITY"
    e.handle(lim(2, 1, "r", SELL, 100, 4))
    assert e.handle(cancel(S, 3, 2))[0]["reason"] == "USER_REQUESTED"
    assert e.handle(cancel(S, 4, 2))[0]["type"] == "CancelRejected"
