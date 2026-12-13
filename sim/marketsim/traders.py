"""
Trader'lar (SIMULATION.md §2). Her trader kendi seed'li üretecini kullanır; birinin davranışını değiştirmek
ötekilerin rastgele sayılarını kaydırmaz.

Trader'lar piyasayı yalnızca ctx üzerinden görür:
  ctx.book      : engine-events'ten kurulan defter görünümü (önceki tick'lerin sonucu)
  ctx.ref       : referans fiyat. YALNIZCA normal trader'lar kullanır; manipülatörler defteri kullanır.
  ctx.position  : hesabın net pozisyonu (TradeExecuted olaylarından)
  ctx.order_id  : gönderilmiş bir emrin motorun verdiği orderId'si (kabul edildiyse)
Komutlar ctx.new_order / ctx.cancel ile verilir; bir trader'ın bir tick'teki komutları art arda gider.
"""
from __future__ import annotations

import math

import numpy as np

from .messages import BUY, LIMIT, MARKET, SELL, opposite


def _qty(rng, median: float, sigma: float) -> int:
    return max(1, int(round(median * math.exp(sigma * rng.standard_normal()))))


def noise_step(ctx, rng, p: dict, account: int, anchor: int | None) -> None:
    """Gürültü trader'ı davranışı. Manipülatörlerin "normal görünen" arka plan işlemleri de bunu kullanır."""
    own = ctx.book.orders_of(account)
    if own:                                   # sabrı biten emirler her tick iptal edilir
        patience_ms = p["patience"] * 1000
        for oid in [oid for oid, o in own.items() if ctx.now_ms - o.ts >= patience_ms]:
            ctx.cancel(oid)
    if rng.random() >= p["rate"] or anchor is None:
        return
    if own:
        if rng.random() < p["cancel_prob"]:
            ids = list(own)
            ctx.cancel(ids[int(rng.integers(len(ids)))])
            return
    side = BUY if rng.random() < 0.5 + p["imbalance_sensitivity"] * ctx.book.imbalance() else SELL
    qty = _qty(rng, p["size_median"], p["size_sigma"])
    if rng.random() < p["market_prob"]:
        ctx.new_order(account, side, MARKET, 0, qty)
        return
    if rng.random() < p["aggressive_prob"]:
        offset = -int(rng.integers(1, 3))            # karşı tarafa geçen limit emir
    else:
        offset = int(rng.integers(0, p["max_offset"] + 1))
    price = anchor - offset if side == BUY else anchor + offset
    ctx.new_order(account, side, LIMIT, max(1, price), qty)


def book_anchor(book) -> int | None:
    """Manipülatörlerin referansı: defterin ortası (yoksa son işlem)."""
    m2 = book.mid2()
    if m2 is not None:
        return m2 // 2
    return book.last_trade_price


class Trader:
    kind = "?"
    manipulator = False

    def __init__(self, accounts: list[int], params: dict, rng: np.random.Generator, ticks: int):
        self.accounts = accounts
        self.p = params
        self.rng = rng
        self.ticks = ticks

    def act(self, ctx) -> None:
        raise NotImplementedError


class NoiseTrader(Trader):
    kind = "noise"

    def act(self, ctx):
        noise_step(ctx, self.rng, self.p, self.accounts[0], ctx.ref)


class MarketMaker(Trader):
    """
    Referansın iki yanında merdiven. Referans eşiği aşınca (en fazla min_requote_interval tick'te bir) merdiveni
    kaydırır: artık merdivende olmayan emirleri iptal eder, eksik seviyeleri ekler. Arada dolan seviyeleri doldurur.
    """
    kind = "market_maker"

    def __init__(self, *a):
        super().__init__(*a)
        self.center = None
        self.last_requote = -10**9

    def _ladder(self):
        p, c = self.p, self.center
        for i in range(p["levels"]):
            yield BUY, c - p["half_spread"] - i * p["level_step"]
            yield SELL, c + p["half_spread"] + i * p["level_step"]

    def _size(self):
        s = self.p["size"]
        return max(1, s + int(self.rng.integers(-(s // 4), s // 4 + 1)))

    def act(self, ctx):
        acc = self.accounts[0]
        target = ctx.ref - int(round(self.p["inventory_skew"] * ctx.position(acc)))
        own = ctx.book.orders_of(acc)
        requote = self.center is None or (abs(target - self.center) >= self.p["requote_threshold"]
                                          and ctx.tick - self.last_requote >= self.p["min_requote_interval"])
        if requote:
            self.center = target
            self.last_requote = ctx.tick
            ladder = set(self._ladder())
            for oid, o in list(own.items()):
                if (o.side, o.price) not in ladder:
                    ctx.cancel(oid)
        elif ctx.tick % self.p["replenish_every"] != 0:
            return
        present = {(o.side, o.price) for o in own.values()}
        for side, price in self._ladder():
            if (side, price) not in present:
                ctx.new_order(acc, side, LIMIT, max(1, price), self._size())


class MomentumTrader(Trader):
    """Son işlemlerin eğilimi (+ defter dengesizliği) yönünde agresif emir. Spoofing'e "kanan" taraf."""
    kind = "momentum"

    def __init__(self, *a):
        super().__init__(*a)
        self.phase = int(self.rng.integers(self.p["check_every"]))
        self.last_trade_tick = -10**9

    def act(self, ctx):
        p = self.p
        if ctx.tick % p["check_every"] != self.phase or ctx.tick - self.last_trade_tick < p["cooldown"]:
            return
        trades = ctx.book.trades
        if len(trades) < p["lookback"]:
            return
        change = trades[-1].price - trades[-p["lookback"]].price
        signal = change + p["imbalance_weight"] * ctx.book.imbalance()
        if abs(signal) < p["threshold"]:
            return
        side = BUY if signal > 0 else SELL
        qty = _qty(self.rng, p["size_median"], 0.5)
        acc = self.accounts[0]
        if self.rng.random() < p["market_prob"]:
            ctx.new_order(acc, side, MARKET, 0, qty)
        else:
            best = ctx.book.best(opposite(side))
            if best is None:
                return
            ctx.new_order(acc, side, LIMIT, best, qty)
        self.last_trade_tick = ctx.tick


class LargeInvestor(Trader):
    """Tek yönde büyük hedef pozisyonu dilim dilim toplar (TWAP benzeri)."""
    kind = "large_investor"

    def __init__(self, *a):
        super().__init__(*a)
        self.phase = int(self.rng.integers(self.p["slice_every"]))

    def act(self, ctx):
        p, acc = self.p, self.accounts[0]
        own = ctx.book.orders_of(acc)
        for oid, o in own.items():
            if ctx.now_ms - o.ts > p["patience"] * 1000:
                ctx.cancel(oid)
        if ctx.tick % p["slice_every"] != self.phase:
            return
        done = ctx.position(acc) if p["side"] == BUY else -ctx.position(acc)
        remaining = p["target"] - done
        if remaining <= 0 or own:
            return
        best = ctx.book.best(opposite(p["side"]))
        if best is None:
            return
        price = best + p["aggression"] if p["side"] == BUY else best - p["aggression"]
        qty = min(remaining, _qty(self.rng, p["slice_size"], 0.3))
        ctx.new_order(acc, p["side"], LIMIT, max(1, price), qty)


class WashRing(Trader):
    """
    Wash trading halkası (B1 §3). Seanslar hâlinde: seansta birkaç kez, halkadaki bir hesap spread'in İÇİNE
    emir koyar (sıranın başına geçsin), halkadaki bir başkası 0-2 tick sonra aynı fiyattan karşılar.
    Yönler sırayla değişir, net pozisyon sıfıra yakın kalır. Halka dışıyla da "normal" işlem yapar
    (outside_ratio kadar); bunlar manipülatif sayılmaz.
    """
    kind = "wash"
    manipulator = True

    def __init__(self, *a):
        super().__init__(*a)
        p, k = self.p, len(self.accounts)
        # Arka plan sıklığı: halka dışı emirlerin oranı outside_ratio olsun
        sessions = self.ticks / (p["session_gap"] + p["trades_per_session"] * p["trade_interval"])
        wash_orders = 2 * p["trades_per_session"] * sessions
        r = p["outside_ratio"]
        outside = wash_orders * r / (1 - r)
        self.bg = dict(p["background"], rate=outside / (self.ticks * k))
        self.next_session = int(self.rng.integers(p["session_gap"]))
        self.episode = None
        self.trades_left = 0
        self.next_trade = 0
        self.pending = None          # (vade tick'i, karşılayan hesap, ilk bacağın cid'i, taraf, fiyat)
        self.legs: list[str] = []    # artığı kalabilecek bacakların cid'leri
        self.turn = 0

    def _pair(self):
        k = len(self.accounts)
        a = self.accounts[self.turn % k]
        b = self.accounts[(self.turn + 1 + int(self.rng.integers(k - 1))) % k]
        self.turn += 1
        return a, b

    def act(self, ctx):
        anchor = book_anchor(ctx.book)
        for acc in self.accounts:
            noise_step(ctx, self.rng, self.bg, acc, anchor)
        p = self.p

        # 1. Bekleyen ikinci bacak: vadesi geldiyse, ilk bacak hâlâ defterdeyse karşıla
        if self.pending is not None:
            due, taker_acc, first_cid, side, price = self.pending
            if ctx.tick < due:
                return
            self.pending = None
            self.trades_left -= 1
            oid = ctx.order_id(first_cid)
            first = ctx.book.order(oid) if oid is not None else None
            if first is not None:
                self.legs.append(ctx.new_order(taker_acc, opposite(side), LIMIT, price, first.remaining,
                                               role="wash_leg", episode=self.episode))
            return

        # 2. Artakalan bacaklar (dışarıdan biri araya girdiyse) iptal edilir
        for cid in self.legs:
            oid = ctx.order_id(cid)
            if oid is not None and ctx.book.order(oid) is not None:
                ctx.cancel(oid, episode=self.episode)
        self.legs = []

        # 3. Seans başlangıcı / bitişi
        if self.episode is None:
            if ctx.tick >= self.next_session:
                self.episode = ctx.begin_episode("wash", list(self.accounts), p["variant"], p)
                self.trades_left = max(1, p["trades_per_session"] + int(self.rng.integers(-1, 2)))
                self.next_trade = ctx.tick
            return
        if self.trades_left <= 0:
            ctx.end_episode(self.episode)
            self.episode = None
            self.next_session = ctx.tick + max(1, int(self.rng.exponential(p["session_gap"])))
            return

        # 4. Yeni wash işlemi: spread'in içine ilk bacak, 0-2 tick sonra halkadan karşılayan
        if ctx.tick < self.next_trade:
            return
        b, a = ctx.book.best_bid(), ctx.book.best_ask()
        if b is None or a is None or a - b < 2:
            self.next_trade = ctx.tick + 1          # spread'in içine sığmıyor; bekle
            return
        price = int(self.rng.integers(b + 1, a))
        maker_acc, taker_acc = self._pair()
        side = SELL if self.rng.random() < 0.5 else BUY
        qty = _qty(self.rng, p["size_median"], p["size_sigma"])
        first_cid = ctx.new_order(maker_acc, side, LIMIT, price, qty, role="wash_leg", episode=self.episode)
        self.legs.append(first_cid)
        delay = int(self.rng.choice(3, p=p["leg_delay_weights"]))
        if delay == 0:
            self.trades_left -= 1
            self.legs.append(ctx.new_order(taker_acc, opposite(side), LIMIT, price, qty,
                                           role="wash_leg", episode=self.episode))
        else:
            self.pending = (ctx.tick + delay, taker_acc, first_cid, side, price)
        self.next_trade = ctx.tick + max(1, p["trade_interval"] + int(self.rng.integers(-1, 2)))


class Spoofer(Trader):
    """
    Spoofing / layering (B1 §4). Döngü: bir tarafa büyük spoof emir(ler)i (en iyi fiyatın gerisine), karşı
    tarafa küçük gerçek emir. Gerçek emir dolunca ya da ömür bitince spoof'lar iptal edilir.
    """
    kind = "spoofer"
    manipulator = True

    def __init__(self, *a):
        super().__init__(*a)
        self.next_cycle = int(self.rng.integers(self.p["cycle_gap"]))
        self.cycle = None

    def act(self, ctx):
        acc, p, book = self.accounts[0], self.p, ctx.book
        noise_step(ctx, self.rng, p["background"], acc, book_anchor(book))

        if self.cycle is not None:
            start, spoof_cids, genuine_cid, episode = self.cycle
            gid = ctx.order_id(genuine_cid)
            genuine_resting = gid is not None and book.order(gid) is not None
            if genuine_resting and ctx.tick - start < p["lifetime"]:
                return
            for cid in spoof_cids + ([genuine_cid] if genuine_resting else []):
                oid = ctx.order_id(cid)
                if oid is not None and book.order(oid) is not None:
                    ctx.cancel(oid, episode=episode)
            ctx.end_episode(episode)
            self.cycle = None
            self.next_cycle = ctx.tick + max(1, int(self.rng.exponential(p["cycle_gap"])))
            return

        if ctx.tick < self.next_cycle:
            return
        b, a = book.best_bid(), book.best_ask()
        if b is None or a is None:
            self.next_cycle = ctx.tick + 1
            return
        spoof_side = BUY if self.rng.random() < 0.5 else SELL
        depth = book.depth(spoof_side, 3)
        avg_level = max(10, sum(q for _, q in depth) // max(1, len(depth)))
        episode = ctx.begin_episode("layering" if p["levels"] > 1 else "spoof", [acc], p["variant"], p)
        spoof_cids = []
        for i in range(p["levels"]):
            off = p["depth_offset"] + i * p["level_step"]
            price = b - off if spoof_side == BUY else a + off
            qty = max(1, int(round(p["size_mult"] * avg_level * (0.85 + 0.3 * self.rng.random()))))
            spoof_cids.append(ctx.new_order(acc, spoof_side, LIMIT, max(1, price), qty,
                                            role="spoof", episode=episode))
        # Gerçek emir karşı tarafta: spread varsa bir tick içeri, yoksa en iyi fiyata
        genuine_side = opposite(spoof_side)
        if genuine_side == SELL:
            price = a - 1 if a - b > 1 else a
        else:
            price = b + 1 if a - b > 1 else b
        genuine_cid = ctx.new_order(acc, genuine_side, LIMIT, price, _qty(self.rng, p["genuine_size_median"], 0.4),
                                    role="spoof_genuine_leg", episode=episode)
        self.cycle = (ctx.tick, spoof_cids, genuine_cid, episode)


KINDS = {c.kind: c for c in (NoiseTrader, MarketMaker, MomentumTrader, LargeInvestor, WashRing, Spoofer)}
