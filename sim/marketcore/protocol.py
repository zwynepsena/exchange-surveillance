"""Constants of the engine's public message format (the Java JsonCodec)."""
from __future__ import annotations

BUY, SELL = "BUY", "SELL"
LIMIT, MARKET = "LIMIT", "MARKET"


def opposite(side: str) -> str:
    return SELL if side == BUY else BUY
