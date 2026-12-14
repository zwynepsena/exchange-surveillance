"""
The engine's public message format: exactly the same JSON as the Java JsonCodec.

Commands are plain dicts; key order matches the order Java writes. Price and quantity are ALWAYS Python ints
(PLAN.md, decision 10). NumPy integers, bools and floats are rejected before being written to JSON: the Java side
rejects 100.0 anyway, but we want to catch the mistake at its source. Used by the simulator (marketsim) and by the
panel's manual order entry (surveillance), which must not import the simulator.
"""
from __future__ import annotations

import json

VERSION = 1
BUY, SELL = "BUY", "SELL"
LIMIT, MARKET = "LIMIT", "MARKET"
ORDERS_TOPIC, EVENTS_TOPIC = "orders", "engine-events"

_INT_FIELDS = ("v", "timestamp", "accountId", "price", "quantity", "orderId")


def opposite(side: str) -> str:
    return SELL if side == BUY else BUY


def new_order(symbol: str, ts: int, account_id: int, client_order_id: str, side: str, order_type: str,
              price: int, quantity: int) -> dict:
    return {"v": VERSION, "type": "NewOrder", "symbol": symbol, "timestamp": ts,
            "accountId": account_id, "clientOrderId": client_order_id, "side": side,
            "orderType": order_type, "price": price, "quantity": quantity}


def cancel(symbol: str, ts: int, order_id: int) -> dict:
    return {"v": VERSION, "type": "Cancel", "symbol": symbol, "timestamp": ts, "orderId": order_id}


def check_ints(msg: dict) -> None:
    """Checks that the integer fields really are (non-bool) Python ints."""
    for f in _INT_FIELDS:
        if f in msg and type(msg[f]) is not int:
            raise TypeError(f"field {f} must be a Python int, got {type(msg[f]).__name__}: {msg!r}")


def encode(msg: dict) -> str:
    check_ints(msg)
    return json.dumps(msg, separators=(",", ":"), ensure_ascii=False)


def decode(raw: str | bytes) -> dict:
    return json.loads(raw)
