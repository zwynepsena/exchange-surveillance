"""
Real path: Kafka + the Java engine. To run:
    docker compose up -d && mvn -q compile exec:exec      (in a separate terminal)
    MARKETSIM_KAFKA=localhost:9092 uv run pytest -m kafka
Each run uses unique symbols (the engine can see a symbol only once; see SymbolAlreadyUsed).
"""
import os
import uuid

import pytest

from marketsim import report
from marketsim.gateway import KafkaGateway, LocalGateway
from marketsim.simulator import SymbolAlreadyUsed, run_day

BOOTSTRAP = os.environ.get("MARKETSIM_KAFKA")
pytestmark = [pytest.mark.kafka,
              pytest.mark.skipif(not BOOTSTRAP, reason="MARKETSIM_KAFKA not set (needs Kafka + EngineApp)")]


def _with_symbol(cfg, symbol):
    return dict(cfg, symbol=symbol, ticks=400)


def _strip_symbol(msgs):
    return [{k: v for k, v in m.items() if k != "symbol"} for m in msgs]


def _kafka_run(cfg):
    gw = KafkaGateway(BOOTSTRAP, cfg["symbol"])
    try:
        return run_day(cfg, gw)
    finally:
        gw.close()


def test_kafka_runs_are_deterministic_and_match_reference_engine(short_test_day):
    run_id = uuid.uuid4().hex[:8]
    a = _kafka_run(_with_symbol(short_test_day, f"SIM-T{run_id}-A"))
    b = _kafka_run(_with_symbol(short_test_day, f"SIM-T{run_id}-B"))
    local_cfg = _with_symbol(short_test_day, "SIM-LOCAL")
    ref = run_day(local_cfg, LocalGateway("SIM-LOCAL"))

    assert len(a.commands) > 500
    # 1. Determinism: same config (only the symbol differs) → same commands and same events
    assert _strip_symbol(a.commands) == _strip_symbol(b.commands)
    assert _strip_symbol(a.events) == _strip_symbol(b.events)
    # 2. The Python reference engine produces exactly the same events as the Java engine (so tuning can rely on it)
    assert _strip_symbol(a.events) == _strip_symbol(ref.events)
    # 3. Label integrity against the real engine's events
    assert report.label_integrity(a.events, a.order_labels) == []


def test_reusing_a_symbol_is_refused(short_day):
    cfg = dict(short_day, symbol=f"SIM-T{uuid.uuid4().hex[:8]}", ticks=30)
    _kafka_run(cfg)
    with pytest.raises(SymbolAlreadyUsed):
        _kafka_run(cfg)
