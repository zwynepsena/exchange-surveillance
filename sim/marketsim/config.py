"""
Gün yapılandırması (SIMULATION.md §2-4). Tek kaynak config.yaml'dır: simülasyon yalnızca ondan çalışır.

Seed'ler: Python'un hash()'i süreçten sürece değişir; bunun yerine numpy SeedSequence([ana_seed, gün, akış])
kullanılır. Akış 0 = yapılandırma örneklemesi, akış 1 = simülasyonun kendisi. Böylece aynı (ana_seed, gün)
her makinede, her çalıştırmada aynı yapılandırmayı ve aynı veriyi verir.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import yaml

DAYS = 30
TRAIN_DAYS = range(1, 21)
VAL_DAYS = range(21, 26)
TEST_DAYS = range(26, 31)

DEFAULT_TICKS = 6500
START_PRICE = 10_000                     # 1 tick = 0,01 TL → 100,00 TL
DAY0_START_MS = 1_767_596_400_000        # 2026-01-05 07:00 UTC (10:00 İstanbul)
DAY_MS = 86_400_000

MANIPULATOR_RATIO = (0.05, 0.10)
MAX_ATTEMPTS = 1000

STREAM_CONFIG, STREAM_SIM = 0, 1

MANIPULATOR_KINDS = ("wash", "spoofer")


def symbol_of(day: int) -> str:
    return f"SIM-D{day:03d}"


def split_of(day: int) -> str:
    if day in TRAIN_DAYS:
        return "train"
    if day in VAL_DAYS:
        return "val"
    if day in TEST_DAYS:
        return "test"
    raise ValueError(f"Gün 1-{DAYS} arasında olmalı: {day}")


def rng_for(seed: int, day: int, stream: int) -> np.random.Generator:
    return np.random.default_rng(np.random.SeedSequence([seed, day, stream]))


# ---------------------------------------------------------------------- örnekleme yardımcıları
# Hepsi Python float/int döndürür: YAML'a numpy tipi yazılmasın.

def _u(rng, a, b) -> float:
    return round(float(rng.uniform(a, b)), 4)


def _i(rng, a, b) -> int:
    return int(rng.integers(a, b + 1))


def _logn(rng, median, sigma) -> float:
    return round(float(median * np.exp(sigma * rng.standard_normal())), 4)


def _clip(x, lo, hi) -> float:
    return min(max(x, lo), hi)


def noise_params(rng, rate_scale: float = 1.0) -> dict:
    """Gürültü trader'ı. Hesaplar arasında geniş çeşitlilik: hiçbir tekil özellik bir türü tek başına ele vermesin."""
    big = bool(rng.random() < 0.15)        # "büyük" bireysel yatırımcılar: emir büyüklüğü dağılımının kuyruğu
    fast = bool(rng.random() < 0.25)       # hızlı iptal edenler (algoritmik bireysel): emirleri 1-3 sn yaşar
    return {
        "rate": round(_clip(_logn(rng, 0.02, 0.8) * rate_scale, 0.002, 0.25), 5),
        "size_median": _logn(rng, 60, 0.5) if big else _logn(rng, 8, 0.6),
        "size_sigma": _u(rng, 0.3, 0.9),
        "market_prob": _u(rng, 0.02, 0.25),
        "aggressive_prob": _u(rng, 0.02, 0.15),
        "cancel_prob": _u(rng, 0.03, 0.6),
        "max_offset": _i(rng, 1, 8),
        # diğerleri log-uniform 1-900 tick: geniş bir yelpaze
        "patience": _i(rng, 1, 3) if fast else max(1, int(round(float(np.exp(rng.uniform(0.0, np.log(900))))))),
        "imbalance_sensitivity": _u(rng, 0.0, 0.4),
    }


def market_maker_params(rng) -> dict:
    return {
        "levels": _i(rng, 2, 3),
        "half_spread": _i(rng, 1, 3),
        "level_step": _i(rng, 1, 2),
        "size": _i(rng, 15, 60),
        "requote_threshold": _i(rng, 1, 3),
        "min_requote_interval": _i(rng, 10, 30),
        "replenish_every": _i(rng, 4, 12),
        "inventory_skew": _u(rng, 0.0, 0.02),
    }


def momentum_params(rng) -> dict:
    return {
        "lookback": _i(rng, 10, 50),
        "threshold": _i(rng, 2, 6),
        "check_every": _i(rng, 3, 20),
        "imbalance_weight": _u(rng, 0.0, 6.0),
        "size_median": _logn(rng, 15, 0.5),
        "market_prob": _u(rng, 0.3, 0.9),
        "cooldown": _i(rng, 10, 60),
    }


def large_investor_params(rng) -> dict:
    return {
        "side": "BUY" if rng.random() < 0.5 else "SELL",
        "target": _i(rng, 2_000, 9_000),
        "slice_every": _i(rng, 20, 90),
        "slice_size": _i(rng, 40, 150),
        "aggression": _i(rng, 0, 1),
        "patience": _i(rng, 5, 30),
    }


def wash_params(rng, split: str, n_accounts: int, unseen: str | None) -> dict:
    p = {
        "variant": unseen or "seen",
        "outside_ratio": _u(rng, 0.0, 0.2),
        "session_gap": _i(rng, 300, 900),
        "trades_per_session": _i(rng, 3, 10),
        "trade_interval": _i(rng, 2, 10),
        "leg_delay_weights": [0.15, 0.45, 0.4],  # 2. bacak 0/1/2 tick sonra
        "size_median": _logn(rng, 10, 0.5),
        "size_sigma": _u(rng, 0.2, 0.6),
        "background": noise_params(rng, rate_scale=1.0),
    }
    if unseen == "hidden":
        p["outside_ratio"] = _u(rng, 0.3, 0.4)
    return p


SPOOF_UNSEEN = ("thin", "huge", "short", "long", "layering")


def spoofer_params(rng, unseen: str | None) -> dict:
    p = {
        "variant": unseen or "seen",
        "size_mult": _u(rng, 3, 6),
        "lifetime": _i(rng, 2, 5),
        "levels": 1,
        "level_step": 1,
        "depth_offset": _i(rng, 1, 3),
        "cycle_gap": _i(rng, 60, 200),
        "genuine_size_median": _logn(rng, 8, 0.5),
        "background": noise_params(rng, rate_scale=0.8),
    }
    if unseen == "thin":
        p["size_mult"] = _u(rng, 2, 3)
    elif unseen == "huge":
        p["size_mult"] = _u(rng, 8, 10)
    elif unseen == "short":
        p["lifetime"] = 1
    elif unseen == "long":
        p["lifetime"] = _i(rng, 8, 12)
    elif unseen == "layering":
        p["levels"] = _i(rng, 2, 4)
    return p


# ---------------------------------------------------------------------- gün

def _sample_counts(rng, split: str) -> dict:
    rings = _i(rng, 2, 4)
    if split == "test":
        # Görülmemiş varyant: 4 hesaplı halka (eğitimde en çok 3)
        ring_sizes = [4 if rng.random() < 0.5 else _i(rng, 2, 3) for _ in range(rings)]
    else:
        ring_sizes = [_i(rng, 2, 3) for _ in range(rings)]
    return {
        "market_maker": _i(rng, 2, 3),
        "noise": _i(rng, 120, 180),
        "momentum": _i(rng, 5, 10),
        "large_investor": _i(rng, 2, 3),
        "wash_rings": ring_sizes,
        "spoofer": _i(rng, 3, 5),
    }


def _ratio(counts: dict) -> tuple[int, int]:
    manip = sum(counts["wash_rings"]) + counts["spoofer"]
    total = manip + counts["market_maker"] + counts["noise"] + counts["momentum"] + counts["large_investor"]
    return manip, total


def sample_day_config(seed: int, day: int, ticks: int = DEFAULT_TICKS) -> dict:
    split = split_of(day)
    rng = rng_for(seed, day, STREAM_CONFIG)

    # Manipülatör hesap oranı %5-10 dışındaysa AYNI üreteçten yeniden örnekle: deterministik
    for attempt in range(1, MAX_ATTEMPTS + 1):
        counts = _sample_counts(rng, split)
        manip, total = _ratio(counts)
        if MANIPULATOR_RATIO[0] <= manip / total <= MANIPULATOR_RATIO[1]:
            break
    else:
        raise RuntimeError(f"Gün {day}: {MAX_ATTEMPTS} denemede uygun oran bulunamadı")

    # Hesap id'leri: rastgele ve karışık; türle hiçbir ilişkisi yok
    account_ids = [int(a) for a in rng.choice(np.arange(10_000, 100_000), size=total, replace=False)]
    take = iter(account_ids)

    traders = []
    for _ in range(counts["market_maker"]):
        traders.append({"kind": "market_maker", "accounts": [next(take)], "params": market_maker_params(rng)})
    for _ in range(counts["noise"]):
        traders.append({"kind": "noise", "accounts": [next(take)], "params": noise_params(rng)})
    for _ in range(counts["momentum"]):
        traders.append({"kind": "momentum", "accounts": [next(take)], "params": momentum_params(rng)})
    for _ in range(counts["large_investor"]):
        traders.append({"kind": "large_investor", "accounts": [next(take)], "params": large_investor_params(rng)})
    for size in counts["wash_rings"]:
        unseen = None
        if split == "test":
            if size == 4:
                unseen = "big_ring"
            elif rng.random() < 0.5:
                unseen = "hidden"
        traders.append({"kind": "wash", "accounts": [next(take) for _ in range(size)],
                        "params": wash_params(rng, split, size, unseen)})
    for _ in range(counts["spoofer"]):
        unseen = None
        if split == "test" and rng.random() < 0.7:
            unseen = SPOOF_UNSEEN[int(rng.integers(len(SPOOF_UNSEEN)))]
        traders.append({"kind": "spoofer", "accounts": [next(take)], "params": spoofer_params(rng, unseen)})

    return {
        "symbol": symbol_of(day),
        "day": day,
        "seed": seed,
        "split": split,
        "ticks": ticks,
        "day_start_ms": DAY0_START_MS + (day - 1) * DAY_MS,
        "price": {"start": START_PRICE, "sigma": _u(rng, 0.4, 1.5)},
        "sampling_attempts": attempt,
        "counts": {**{k: v for k, v in counts.items() if k != "wash_rings"},
                   "wash_rings": len(counts["wash_rings"]), "wash_ring_sizes": counts["wash_rings"],
                   "accounts": total, "manipulator_accounts": manip},
        "manipulator_account_ratio": round(manip / total, 4),
        "traders": traders,
    }


def write_config(cfg: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True), encoding="utf-8")


def read_config(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))
