"""Detector (surveillance): isolation from the simulator, feature correctness, window labels, live == offline."""
import ast
import math
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from marketsim.engine_ref import ReferenceEngine
from marketsim.gateway import LocalGateway
from marketsim.messages import BUY, LIMIT, SELL, cancel, new_order
from marketsim.simulator import run_day
from surveillance.dataset import window_labels
from surveillance.features import FEATURE_COLUMNS, IMPACT_MS, WINDOW_MS, FeatureBuilder, build_features

ROOT = Path(__file__).resolve().parents[1]
S = "SIM-T"
T0 = 1_767_596_400_000          # a window boundary (07:00 UTC)


def _imports(package: str) -> set[str]:
    names = set()
    for path in (ROOT / package).glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names |= {a.name.split(".")[0] for a in node.names}
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names.add(node.module.split(".")[0])
    return names


def test_detector_and_shared_core_never_import_the_simulator():
    assert "marketsim" not in _imports("surveillance")
    assert not {"marketsim", "surveillance"} & _imports("marketcore")
    probe = ("import sys, surveillance.features, surveillance.dataset, surveillance.live, surveillance.explain; "
             "print(any(m.split('.')[0] == 'marketsim' for m in sys.modules))")
    out = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, cwd=ROOT, check=True)
    assert out.stdout.strip() == "False"


# ---------------------------------------------------------------------- hand-built scenario

class Market:
    def __init__(self):
        self.engine = ReferenceEngine(S)
        self.events: list[dict] = []
        self.n = 0

    def order(self, ts, acc, side, price, qty) -> int:
        self.n += 1
        ev = self.engine.handle(new_order(S, T0 + ts, acc, f"c{self.n}", side, LIMIT, price, qty))
        self.events += ev
        return ev[0]["orderId"]

    def cancel(self, ts, oid):
        self.events += self.engine.handle(cancel(S, T0 + ts, oid))


@pytest.fixture
def scenario():
    m = Market()
    m.order(1, 1, BUY, 90, 10)                 # background quotes: bid 90, ask 110
    m.order(2, 1, SELL, 110, 10)
    big = m.order(1000, 7, BUY, 90, 90)         # spoofer: 90 % of the 90 level
    m.order(1001, 7, SELL, 100, 5)              # its genuine order on the other side
    m.order(2000, 2, BUY, 100, 5)               # someone takes the genuine order
    m.cancel(2500, big)                         # spoof cancelled 0.5 s after the fill
    m.order(3000, 3, SELL, 102, 4)              # wash: 3 → 4, then 4 → 3
    m.order(3001, 4, BUY, 102, 4)
    m.order(4000, 4, SELL, 103, 4)
    m.order(4001, 3, BUY, 103, 4)
    return m


def _row(rows, acc):
    return next(r for r in rows if r["account_id"] == acc)


def test_spoof_and_wash_features(scenario):
    m = scenario
    m.order(WINDOW_MS + IMPACT_MS, 1, BUY, 80, 1)   # closes window 0
    rows = build_features(m.events)
    sp = _row(rows, 7)
    assert sp["window_start"] == T0
    assert sp["n_orders"] == 2 and sp["n_cancels"] == 1
    assert sp["cancel_ratio_qty"] == pytest.approx(90 / 95)
    assert sp["unfilled_cancel_share"] == 1 and sp["cancel_after_fill_share"] == 1
    assert sp["level_share_max"] == 1.0              # the genuine order opened a new level: 100 % of it
    assert sp["level_share_median"] == pytest.approx(0.95)
    assert sp["depth_share_max"] == pytest.approx(0.9)
    assert sp["side_asymmetry"] == 1.0
    assert sp["lifetime_median_s"] == pytest.approx(1.5)
    assert sp["large_lifetime_median_s"] == pytest.approx(1.5)
    assert sp["impact_median"] == 0.0               # the big order joined the existing best bid: mid unchanged
    wash = _row(rows, 3)
    assert wash["n_trades"] == 2 and wash["volume"] == 8
    assert wash["cp_herfindahl"] == 1 and wash["top_cp_share"] == 1 and wash["reciprocal_cp_share"] == 1
    assert wash["net_to_volume"] == 0
    assert wash["roundtrip_share"] == 1 and wash["top_cp_trades"] == 2
    assert wash["pair_dependence"] == 1                # all of account 4's volume was with account 3
    assert math.isnan(wash["cancel_ratio_qty"]) is False and wash["n_cancels"] == 0
    assert set(FEATURE_COLUMNS) <= set(sp)


def test_window_closes_only_after_window_end_plus_impact_horizon(scenario):
    m = scenario
    b = FeatureBuilder(S)
    assert all(b.feed(e) == [] for e in m.events)
    m.order(WINDOW_MS + IMPACT_MS - 1, 1, BUY, 80, 1)
    assert b.feed(m.events[-2]) == [] and b.feed(m.events[-1]) == []
    m.order(WINDOW_MS + IMPACT_MS, 1, BUY, 80, 1)
    closed = [r for e in m.events[-2:] for r in b.feed(e)]
    assert {r["account_id"] for r in closed} == {1, 2, 3, 4, 7}
    assert all(r["window_start"] == T0 for r in closed)
    rest = b.finish()
    assert [(r["account_id"], r["window_start"]) for r in rest] == [(1, T0 + WINDOW_MS)]
    assert rest[0]["ctx_active_windows"] == 2       # its 30-min context includes window 0


def test_out_of_order_events_are_rejected():
    b = FeatureBuilder(S)
    b.feed({"type": "OrderRejected", "symbol": S, "timestamp": T0 + 10, "accountId": 1})
    with pytest.raises(ValueError):
        b.feed({"type": "OrderRejected", "symbol": S, "timestamp": T0 + 9, "accountId": 1})


def test_episode_based_window_label():
    rows = pd.DataFrame({"account_id": [7, 7, 7, 8], "window_start": [T0, T0 + WINDOW_MS, T0 + 2 * WINDOW_MS, T0]})
    episodes = pd.DataFrame({"type": ["spoof"], "variant": ["seen"], "account_ids": [[7]],
                             "start_ts": [T0 + WINDOW_MS - 1000], "end_ts": [T0 + WINDOW_MS + 1000]})
    accounts = pd.DataFrame({"account_id": [7, 8], "trader_type": ["spoofer", "noise"]})
    out = window_labels(rows, episodes, accounts, WINDOW_MS)
    assert out["y"].tolist() == [True, True, False, False]
    assert out["y_type"].tolist() == ["spoof", "spoof", "none", "none"]
    assert out["trader_type"].tolist() == ["spoofer", "spoofer", "spoofer", "noise"]


# ---------------------------------------------------------------------- live == offline

def test_live_detector_gives_the_same_alerts_as_batch_scoring(short_test_day):
    from lightgbm import LGBMClassifier

    from surveillance import live
    from surveillance.models import Scorer

    events = run_day(short_test_day, LocalGateway(short_test_day["symbol"])).events
    rows = pd.DataFrame(build_features(events))
    X = rows[list(FEATURE_COLUMNS)].astype("float64")
    y = (X["cancel_ratio_qty"].fillna(0) > 0.8).astype(int)          # any target: we only compare the two paths
    model = LGBMClassifier(n_estimators=20, verbose=-1, random_state=0, deterministic=True).fit(X, y)
    threshold = float(np.quantile(model.predict_proba(X)[:, 1], 0.9))
    frozen = {"scorer": Scorer("t", model, "lgbm", {}), "threshold": threshold}

    batch = rows[model.predict_proba(X)[:, 1] >= threshold][["account_id", "window_start"]]
    alerts = live.score_events(events, frozen)
    assert len(alerts) > 0
    assert sorted((a["accountId"], a["windowStart"]) for a in alerts) == sorted(map(tuple, batch.to_numpy().tolist()))
    assert all(a["reasons"] and a["summary"].startswith(f"Account {a['accountId']}") for a in alerts)


# ---------------------------------------------------------------------- test-set guard

def _tiny_features(tmp_path):
    from surveillance import dataset
    rows = []
    for split, day in (("train", 1), ("val", 21), ("test", 26)):
        for i in range(40):
            r = {c: float((i * 7 + day) % 11) for c in FEATURE_COLUMNS}
            r.update(day=day, split=split, symbol=f"SIM-D{day:03d}", account_id=i, window_start=T0,
                     y=i % 5 == 0, y_type="spoof" if i % 5 == 0 else "none", y_variant="seen", trader_type="noise")
            rows.append(r)
    path = dataset.feature_path(tmp_path)
    path.parent.mkdir(parents=True)
    pd.DataFrame(rows).to_parquet(path, index=False)
    return tmp_path


def test_test_rows_are_only_loaded_on_explicit_request(tmp_path):
    from surveillance import dataset
    root = _tiny_features(tmp_path)
    assert set(dataset.load(root)["split"]) == {"train", "val"}
    with pytest.raises(PermissionError):
        dataset.load(root, splits=("train", "val", "test"))
    assert set(dataset.load(root, splits=("test",), include_test=True)["split"]) == {"test"}


def test_test_evaluation_refuses_without_a_frozen_verified_selection(tmp_path, monkeypatch):
    from lightgbm import LGBMClassifier

    from surveillance import b4, models
    monkeypatch.setattr(models, "MODELS_DIR", tmp_path / "models")
    monkeypatch.setattr(models, "FROZEN", tmp_path / "models" / "detector.pkl")
    monkeypatch.setattr(models, "FROZEN_META", tmp_path / "models" / "detector.json")
    with pytest.raises(models.NotFrozen):
        b4.evaluate_test(tmp_path)

    X = pd.DataFrame(np.random.default_rng(0).random((60, len(FEATURE_COLUMNS))), columns=list(FEATURE_COLUMNS))
    m = LGBMClassifier(n_estimators=5, verbose=-1).fit(X, np.arange(60) % 2)
    models.save(models.Scorer("LightGBM", m, "lgbm", {}), 0.5, {})
    models.load_verified()                                   # complete and untouched: accepted
    models.FROZEN.write_bytes(models.FROZEN.read_bytes() + b"x")   # tampered after selection
    with pytest.raises(models.NotFrozen):
        models.load_verified()


def test_every_test_evaluation_is_appended_to_the_log(tmp_path, monkeypatch):
    import json

    from lightgbm import LGBMClassifier

    from surveillance import b4, dataset, models
    root = _tiny_features(tmp_path)
    (root / "raw").mkdir()
    (root / "raw" / "manifest.json").write_text(json.dumps({"seed": 42, "git": {"commit": "abc"}, "days": {}}))
    monkeypatch.setattr(models, "MODELS_DIR", tmp_path / "models")
    monkeypatch.setattr(models, "FROZEN", tmp_path / "models" / "detector.pkl")
    monkeypatch.setattr(models, "FROZEN_META", tmp_path / "models" / "detector.json")
    monkeypatch.setattr(b4, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(b4, "TEST_LOG", tmp_path / "reports" / "test_runs.jsonl")
    df = dataset.load(root)
    X, y = dataset.xy(df)
    m = LGBMClassifier(n_estimators=5, min_child_samples=2, verbose=-1).fit(X, y)
    models.save(models.Scorer("LightGBM", m, "lgbm", {}), 0.5, {})
    b4.evaluate_test(root)
    b4.evaluate_test(root)
    runs = [json.loads(x) for x in b4.TEST_LOG.read_text().splitlines()]
    assert [r["run"] for r in runs] == [1, 2]
    assert all(r["model_sha256_16"] == json.loads(models.FROZEN_META.read_text())["sha256_16"] for r in runs)
    assert all({"timestamp", "git", "metrics", "threshold"} <= set(r) for r in runs)
    assert "run 2" in (tmp_path / "reports" / "TEST_RESULTS.md").read_text()


# ---------------------------------------------------------------------- no labels, no simulator, no future

def test_feature_code_reads_nothing_but_events():
    """features.py may import only the standard library and marketcore: no labels, no data files, no simulator."""
    tree = ast.parse((ROOT / "surveillance" / "features.py").read_text())
    mods = {n.module.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    mods |= {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert mods <= {"__future__", "math", "collections", "dataclasses", "marketcore"}, mods


def test_window_rows_use_no_event_after_the_window_closes(short_day):
    """A window's row is emitted when the first event at or after window end + IMPACT_MS arrives, BEFORE that event
    is applied, and equals the row from the full stream. Replacing everything from that event on changes nothing."""
    events = run_day(short_day, LocalGateway(short_day["symbol"])).events
    full = {(r["account_id"], r["window_start"]): r for r in build_features(events)}
    windows = sorted({r["window_start"] for r in full.values()})
    for ws in windows[:3]:
        cut = next(i for i, e in enumerate(events) if e["timestamp"] >= ws + WINDOW_MS + IMPACT_MS)
        b = FeatureBuilder(short_day["symbol"])
        for e in events[:cut]:
            b.feed(e)
        fake = {"type": "OrderRejected", "symbol": short_day["symbol"], "timestamp": events[cut]["timestamp"],
                "accountId": -1}
        emitted = [r for r in b.feed(fake) if r["window_start"] == ws]
        assert emitted, ws
        for r in emitted:
            expected = full[(r["account_id"], ws)]
            assert r.keys() == expected.keys()
            for k in r:
                same = (r[k] == expected[k]) or (isinstance(r[k], float) and math.isnan(r[k]) and math.isnan(expected[k]))
                assert same, (ws, r["account_id"], k, r[k], expected[k])
