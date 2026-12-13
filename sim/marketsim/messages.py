"""
"orders" komutları ve "engine-events" olayları: Java'daki JsonCodec ile birebir aynı JSON.

Komutlar ve olaylar düz dict olarak taşınır; anahtar sırası Java'nın yazdığı sırayla aynıdır.
Fiyat ve miktar HER ZAMAN Python int'tir (PLAN, Karar 10). NumPy tam sayıları, bool ve float JSON'a
yazılmadan önce reddedilir: Java tarafı 100.0'ı zaten reddeder, ama hatayı burada, kaynağında yakalamak isteriz.
"""
from __future__ import annotations

import json

VERSION = 1
BUY, SELL = "BUY", "SELL"
LIMIT, MARKET = "LIMIT", "MARKET"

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
    """Tam sayı alanlarının gerçekten (bool olmayan) Python int olduğunu doğrular."""
    for f in _INT_FIELDS:
        if f in msg and type(msg[f]) is not int:
            raise TypeError(f"{f} alanı Python int olmalı, {type(msg[f]).__name__} geldi: {msg!r}")


def encode(msg: dict) -> str:
    check_ints(msg)
    return json.dumps(msg, separators=(",", ":"), ensure_ascii=False)


def decode(raw: str | bytes) -> dict:
    return json.loads(raw)
