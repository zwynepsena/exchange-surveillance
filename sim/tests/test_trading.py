"""
The panel's Trade page backend (surveillance.trading). The offline tests feed reference-engine events into the
page's state; the Kafka test needs Kafka + EngineApp:
    MARKETSIM_KAFKA=localhost:9092 uv run pytest -m kafka tests/test_trading.py
"""
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from marketsim.engine_ref import ReferenceEngine
from marketsim.messages import BUY, LIMIT, MARKET, SELL, cancel, new_order
from surveillance.trading import DemoMarket, price_to_ticks, symbol_error, ticks_to_try

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = os.environ.get("MARKETSIM_KAFKA")


def test_symbol_rules():
    assert symbol_error("DEMO-BTC-TRY") is None
    assert symbol_error("ACME.TRY") is None
    for reserved in ("SIM-D030", "LIVE-01", "SIMX"):
        assert "simulator" in symbol_error(reserved)
    for bad in ("", "demo-btc", "DEMO BTC", "-DEMO", "X" * 33):
        assert symbol_error(bad) is not None


def test_price_in_try_becomes_ticks():
    assert price_to_ticks("100") == 10000
    assert price_to_ticks("100.25") == 10025
    assert price_to_ticks(" 0,01 ") == 1
    for bad in ("100.001", "0", "-5", "abc", ""):
        with pytest.raises(ValueError):
            price_to_ticks(bad)
    assert ticks_to_try(10025) == 100.25 and ticks_to_try(None) is None


def test_trading_imports_only_the_shared_core():
    probe = "import sys, surveillance.trading; print(any(m.split('.')[0] == 'marketsim' for m in sys.modules))"
    out = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, cwd=ROOT, check=True)
    assert out.stdout.strip() == "False"


def _offline_market() -> DemoMarket:
    m = DemoMarket.__new__(DemoMarket)        # state only, no Kafka
    m._init_state(300)
    return m


def test_book_events_and_responses_are_rebuilt_from_engine_events():
    sym, eng, m = "DEMO-T", ReferenceEngine("DEMO-T"), _offline_market()
    send = lambda cmd: [m._apply(e) for e in eng.handle(cmd)]
    send(new_order(sym, 1, 1, "a", SELL, LIMIT, 10000, 10))
    send(new_order(sym, 2, 1, "b", SELL, LIMIT, 10100, 5))
    send(new_order(sym, 3, 2, "c", BUY, LIMIT, 10050, 4))         # partial fill at the maker's price 10000
    send(new_order(sym, 4, 2, "c", BUY, LIMIT, 9000, 1))          # duplicate clientOrderId for account 2
    send(new_order(sym, 5, 1, "d", BUY, MARKET, 0, 3))            # self-trade prevention against account 1's asks
    snap = m.snapshot(sym)
    assert snap["asks"] == [(10000, 6), (10100, 5)] and snap["bids"] == []
    assert snap["last"] == 10000
    kinds = [e["type"] for e in snap["events"]]                 # newest first
    assert kinds[0] == "OrderCancelled" and snap["events"][0]["reason"] == "SELF_TRADE_PREVENTION"
    assert m._responses["c"]["type"] == "OrderRejected"
    assert m._responses["c"]["reason"] == "DUPLICATE_CLIENT_ORDER_ID"
    oid = m._responses["a"]["orderId"]
    send(cancel(sym, 6, oid))
    assert m._cancel_results[oid]["reason"] == "USER_REQUESTED"
    assert m.snapshot(sym)["asks"] == [(10100, 5)]


@pytest.mark.kafka
@pytest.mark.skipif(not BOOTSTRAP, reason="MARKETSIM_KAFKA not set (needs Kafka + EngineApp)")
def test_orders_go_through_kafka_and_the_engine():
    sym = f"DEMO-T-{uuid.uuid4().hex[:8].upper()}"              # the engine sees each symbol once per journal
    m = DemoMarket(BOOTSTRAP)
    deadline = time.monotonic() + 300
    while m.caught_up() < 1.0 and time.monotonic() < deadline:
        time.sleep(0.2)
    _, r = m.submit_order(sym, 1, SELL, LIMIT, 10000, 10, wait_s=30)
    assert r["type"] == "OrderAccepted"
    cid, r2 = m.submit_order(sym, 2, BUY, LIMIT, 10050, 4)
    assert r2["type"] == "OrderAccepted"
    _, dup = m.submit_order(sym, 2, BUY, LIMIT, 9000, 1, client_order_id=cid)
    assert dup["type"] == "OrderRejected" and dup["reason"] == "DUPLICATE_CLIENT_ORDER_ID"
    assert m.submit_cancel(sym, r["orderId"])["reason"] == "USER_REQUESTED"
    snap = m.snapshot(sym)
    trades = [e for e in snap["events"] if e["type"] == "TradeExecuted"]
    assert [(t["price"], t["quantity"]) for t in trades] == [(10000, 4)]
    assert snap["asks"] == [] and snap["bids"] == []
