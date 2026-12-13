import itertools

from marketsim import report
from marketcore.book_view import BookView
from marketsim.gateway import LocalGateway, TickTracker
from marketsim.simulator import DaySimulator, SymbolAlreadyUsed, run_day

import pytest


def test_same_config_same_commands_and_events(short_day):
    a = run_day(short_day, LocalGateway(short_day["symbol"]))
    b = run_day(short_day, LocalGateway(short_day["symbol"]))
    assert len(a.commands) > 1000
    assert a.commands == b.commands
    assert a.events == b.events
    assert a.order_labels == b.order_labels and a.episodes == b.episodes


def test_labels_join_exactly_one_engine_result(short_test_day):
    r = run_day(short_test_day, LocalGateway(short_test_day["symbol"]))
    assert report.label_integrity(r.events, r.order_labels) == []
    keys = [(x["symbol"], x["account_id"], x["client_order_id"]) for x in r.order_labels]
    assert len(keys) == len(set(keys))
    cids = [x["client_order_id"] for x in r.order_labels]
    assert all(len(c) == 16 and int(c, 16) >= 0 for c in cids)


def test_every_role_and_episode_type_appears(short_test_day):
    r = run_day(short_test_day, LocalGateway(short_test_day["symbol"]))
    roles = {x["role"] for x in r.order_labels}
    assert {"normal", "spoof", "spoof_genuine_leg", "wash_leg"} <= roles
    for ep in r.episodes:
        assert ep["start_ts"] <= ep["end_ts"]
        members = {x["account_id"] for x in r.order_labels if x["episode_id"] == ep["episode_id"]}
        assert members <= set(ep["account_ids"])


def test_book_view_matches_engine_book(short_day):
    """The book view built from events must exactly match the engine's real book."""
    gw = LocalGateway(short_day["symbol"])
    view = BookView(short_day["symbol"])
    for e in run_day(short_day, gw).events:
        view.apply(e)
    engine_book = {oid: (o.account_id, o.side, o.price, o.remaining) for oid, o in gw.engine._resting.items()}
    view_book = {oid: (o.account_id, o.side, o.price, o.remaining) for oid, o in view._orders.items()}
    assert view_book == engine_book and len(view_book) > 0


def test_tick_tracker_finishes_exactly_at_last_event(short_day):
    """Lockstep: the end of a tick must be derived exactly from the event stream; neither early nor late."""
    sim = DaySimulator(short_day, LocalGateway(short_day["symbol"]))
    r = sim.run()
    by_tick_cmds = {k: list(g) for k, g in itertools.groupby(r.commands, key=lambda c: c["timestamp"] // 1000)}
    by_tick_events = {k: list(g) for k, g in itertools.groupby(r.events, key=lambda e: e["timestamp"] // 1000)}
    assert by_tick_cmds.keys() == by_tick_events.keys()
    for k, cmds in by_tick_cmds.items():
        tracker = TickTracker(cmds)
        evs = by_tick_events[k]
        for i, e in enumerate(evs):
            assert not tracker.done, f"tick {k}: counted as done before event {i}/{len(evs)} arrived"
            tracker.feed(e)
        assert tracker.done, f"tick {k}: all events arrived but not counted as done"


def test_reused_symbol_is_detected(short_day):
    gw = LocalGateway(short_day["symbol"])
    cfg = dict(short_day, ticks=50)
    run_day(cfg, gw)
    with pytest.raises(SymbolAlreadyUsed):
        run_day(cfg, gw)


def test_trader_cannot_use_foreign_account(short_day):
    sim = DaySimulator(short_day, LocalGateway(short_day["symbol"]))
    other = sim.traders[1].accounts[0]
    with pytest.raises(ValueError):
        sim.add_new_order(sim.traders[0], other, "BUY", "LIMIT", 100, 1, "normal", None)


def test_auc_helper():
    assert report.auc([3, 4], [1, 2]) == 1.0
    assert report.auc([1, 2], [3, 4]) == 0.0
    assert report.auc([1, 1], [1, 1]) == 0.5
