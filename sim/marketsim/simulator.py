"""
Simulation of one day: tick-based lockstep (SIMULATION.md §1).

Each tick:
  1. reference price step (random walk)
  2. traders decide in a seeded shuffled order (all of them see the same pre-tick book)
  3. commands go to the engine, and ALL the events they produce are awaited (gateway)
  4. the book view, positions and the clientOrderId → orderId map are updated from the events

Determinism: decisions depend only on the events of earlier ticks and on seeded generators; the engine is
deterministic. Extra safeguard: the engine assigns orderIds to NewOrders in sequence (rejected ones included), the
simulator knows them in advance and checks every result. If the symbol was used before (first orderId is not 1),
the day stops immediately.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from . import config as cfgmod
from . import messages
from marketcore.book_view import BookView
from .gateway import Gateway
from .messages import BUY
from .traders import KINDS

MAX_COMMANDS_PER_TICK = 1000      # timestamp = tick × 1000 + index; the index cannot reach 1000


class SymbolAlreadyUsed(RuntimeError):
    pass


@dataclass
class DayResult:
    config: dict
    commands: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    order_labels: list[dict] = field(default_factory=list)
    episodes: list[dict] = field(default_factory=list)
    accounts: list[dict] = field(default_factory=list)
    ref_prices: list[int] = field(default_factory=list)
    spreads: list[int | None] = field(default_factory=list)


class TickContext:
    """The only interface through which traders see the market and send commands."""

    def __init__(self, sim: "DaySimulator"):
        self._sim = sim
        self.book: BookView = sim.book
        self.tick = 0
        self.now_ms = 0
        self.ref = 0
        self._trader = None

    # -- observing
    def position(self, account: int) -> int:
        return self._sim.positions.get(account, 0)

    def order_id(self, client_order_id: str) -> int | None:
        return self._sim.order_ids.get(client_order_id)

    # -- commands
    def new_order(self, account: int, side: str, order_type: str, price: int, qty: int,
                  role: str = "normal", episode: str | None = None) -> str:
        return self._sim.add_new_order(self._trader, account, side, order_type, price, qty, role, episode)

    def cancel(self, order_id: int, episode: str | None = None) -> None:
        self._sim.add_cancel(order_id, episode)

    # -- labels
    def begin_episode(self, etype: str, accounts: list[int], variant: str, params: dict) -> str:
        return self._sim.begin_episode(etype, accounts, variant, params)

    def end_episode(self, episode_id: str) -> None:
        self._sim.end_episode(episode_id)


class DaySimulator:
    def __init__(self, cfg: dict, gateway: Gateway):
        if gateway.symbol != cfg["symbol"]:
            raise ValueError(f"Gateway {gateway.symbol}, configuration {cfg['symbol']}")
        self.cfg = cfg
        self.symbol = cfg["symbol"]
        self.gateway = gateway
        self.book = BookView(self.symbol)
        self.positions: dict[int, int] = {}
        self.order_ids: dict[str, int] = {}
        self.result = DayResult(config=cfg)

        root = np.random.SeedSequence([cfg["seed"], cfg["day"], cfgmod.STREAM_SIM])
        sim_seq, cid_seq, *trader_seqs = root.spawn(2 + len(cfg["traders"]))
        self.rng = np.random.default_rng(sim_seq)
        self.cid_rng = np.random.default_rng(cid_seq)
        self.traders = [KINDS[t["kind"]](list(t["accounts"]), t["params"], np.random.default_rng(seq), cfg["ticks"])
                        for t, seq in zip(cfg["traders"], trader_seqs)]

        self._used_cids: set[str] = set()
        self._next_order_id = 1
        self._next_episode = 1
        self._open_episodes: dict[str, dict] = {}
        self._batch: list[dict] = []
        self._batch_labels: list[dict] = []
        self._cancelled_this_tick: set[int] = set()
        self.ctx = TickContext(self)

    # ------------------------------------------------------------------ collecting commands

    def _ts(self) -> int:
        if len(self._batch) >= MAX_COMMANDS_PER_TICK:
            raise RuntimeError(f"Tick {self.ctx.tick}: more than {MAX_COMMANDS_PER_TICK} commands")
        return self.ctx.now_ms + len(self._batch)

    def _new_cid(self) -> str:
        while True:
            cid = self.cid_rng.bytes(8).hex()
            if cid not in self._used_cids:
                self._used_cids.add(cid)
                return cid

    def add_new_order(self, trader, account, side, order_type, price, qty, role, episode) -> str:
        if account not in trader.accounts:
            raise ValueError(f"{trader.kind} cannot place orders for another account: {account}")
        cid = self._new_cid()
        ts = self._ts()
        self._batch.append(messages.new_order(self.symbol, ts, int(account), cid, side, order_type,
                                              int(price), int(qty)))
        self._batch_labels.append({
            "symbol": self.symbol, "account_id": int(account), "client_order_id": cid,
            "tick": self.ctx.tick, "ts": ts, "trader_type": trader.kind,
            "is_manipulative": role in ("spoof", "wash_leg"), "role": role, "episode_id": episode,
        })
        if episode is not None:
            self._touch_episode(episode, ts)
        return cid

    def add_cancel(self, order_id: int, episode: str | None) -> None:
        if order_id in self._cancelled_this_tick:
            return
        self._cancelled_this_tick.add(order_id)
        ts = self._ts()
        self._batch.append(messages.cancel(self.symbol, ts, int(order_id)))
        if episode is not None:
            self._touch_episode(episode, ts)

    # ------------------------------------------------------------------ episodes

    def begin_episode(self, etype, accounts, variant, params) -> str:
        eid = f"{self.symbol}-E{self._next_episode:04d}"
        self._next_episode += 1
        self._open_episodes[eid] = {
            "symbol": self.symbol, "episode_id": eid, "type": etype, "account_ids": [int(a) for a in accounts],
            "start_ts": None, "end_ts": None, "variant": variant,
            "params": {k: v for k, v in params.items() if k != "background"},
        }
        return eid

    def _touch_episode(self, eid: str, ts: int) -> None:
        ep = self._open_episodes[eid]
        if ep["start_ts"] is None:
            ep["start_ts"] = ts
        ep["end_ts"] = ts

    def end_episode(self, eid: str) -> None:
        ep = self._open_episodes.pop(eid)
        if ep["start_ts"] is not None:       # an episode that sent no commands is not recorded
            self.result.episodes.append(ep)

    # ------------------------------------------------------------------ events

    def _apply(self, events: list[dict]) -> None:
        for e in events:
            t = e["type"]
            if t in ("OrderAccepted", "OrderRejected"):
                if e["orderId"] != self._next_order_id:
                    if self._next_order_id == 1:
                        raise SymbolAlreadyUsed(
                            f"{self.symbol} was already used in the engine (first orderId {e['orderId']}). "
                            "Reset Kafka (docker compose down -v) or use another symbol.")
                    raise RuntimeError(f"Expected orderId {self._next_order_id}, got {e['orderId']}")
                self._next_order_id += 1
                if t == "OrderAccepted":
                    self.order_ids[e["clientOrderId"]] = e["orderId"]
            elif t == "TradeExecuted":
                q = e["quantity"]
                taker_sign = 1 if e["takerSide"] == BUY else -1
                self.positions[e["takerAccountId"]] = self.positions.get(e["takerAccountId"], 0) + taker_sign * q
                self.positions[e["makerAccountId"]] = self.positions.get(e["makerAccountId"], 0) - taker_sign * q
            self.book.apply(e)

    # ------------------------------------------------------------------ main loop

    def run(self, progress=None) -> DayResult:
        cfg, ctx, res = self.cfg, self.ctx, self.result
        ref = cfg["price"]["start"]
        sigma = cfg["price"]["sigma"]
        for tick in range(cfg["ticks"]):
            ref = max(100, ref + int(round(self.rng.normal(0.0, sigma))))
            ctx.tick, ctx.ref = tick, ref
            ctx.now_ms = cfg["day_start_ms"] + tick * 1000
            self._batch, self._batch_labels = [], []
            self._cancelled_this_tick = set()

            for i in self.rng.permutation(len(self.traders)):
                trader = self.traders[int(i)]
                ctx._trader = trader
                trader.act(ctx)

            if self._batch:
                events = self.gateway.execute(self._batch)
                self._apply(events)
                res.commands.extend(self._batch)
                res.order_labels.extend(self._batch_labels)
                res.events.extend(events)
            res.ref_prices.append(ref)
            res.spreads.append(self.book.spread())
            if progress is not None and tick % 500 == 0:
                progress(tick, len(res.commands))

        for eid in list(self._open_episodes):
            self.end_episode(eid)
        res.accounts = self._account_rows()
        return res

    def _account_rows(self) -> list[dict]:
        rows = []
        ring = 0
        for t, spec in zip(self.traders, self.cfg["traders"]):
            group = None
            if t.kind == "wash":
                ring += 1
                group = f"{self.symbol}-R{ring}"
            for acc in t.accounts:
                rows.append({"symbol": self.symbol, "account_id": int(acc), "trader_type": t.kind,
                             "is_manipulator": t.manipulator, "group_id": group, "params": spec["params"]})
        return rows


def run_day(cfg: dict, gateway: Gateway, progress=None) -> DayResult:
    return DaySimulator(cfg, gateway).run(progress)
