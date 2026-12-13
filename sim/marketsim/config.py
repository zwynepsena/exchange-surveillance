"""
Day configuration (SIMULATION.md §2-4). config.yaml is the single source of truth: the simulation runs from it alone.

Seeds: Python's hash() changes from process to process, so numpy SeedSequence([master_seed, day, stream]) is used
instead. Stream 0 = config sampling, stream 1 = the simulation itself. So the same (master_seed, day) gives the same
configuration and the same data on every machine and every run.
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
START_PRICE = 10_000                     # 1 tick = 0.01 TRY → 100.00 TRY
DAY0_START_MS = 1_767_596_400_000        # 2026-01-05 07:00 UTC (10:00 Istanbul)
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
    raise ValueError(f"Day must be between 1 and {DAYS}: {day}")


def rng_for(seed: int, day: int, stream: int) -> np.random.Generator:
    return np.random.default_rng(np.random.SeedSequence([seed, day, stream]))


# ---------------------------------------------------------------------- sampling helpers
# All return Python float/int, so no numpy types end up in the YAML.

def _u(rng, a, b) -> float:
    return round(float(rng.uniform(a, b)), 4)


def _i(rng, a, b) -> int:
    return int(rng.integers(a, b + 1))


def _logn(rng, median, sigma) -> float:
    return round(float(median * np.exp(sigma * rng.standard_normal())), 4)


def _clip(x, lo, hi) -> float:
    return min(max(x, lo), hi)


def noise_params(rng, rate_scale: float = 1.0) -> dict:
    """Noise trader. Wide variety across accounts, so that no single feature gives a trader type away on its own."""
    big = bool(rng.random() < 0.15)        # "big" retail investors: the tail of the order-size distribution
    fast = bool(rng.random() < 0.25)       # fast cancellers (algorithmic retail): their orders live 1-3 s
    return {
        "rate": round(_clip(_logn(rng, 0.02, 0.8) * rate_scale, 0.002, 0.25), 5),
        "size_median": _logn(rng, 60, 0.5) if big else _logn(rng, 8, 0.6),
        "size_sigma": _u(rng, 0.3, 0.9),
        "market_prob": _u(rng, 0.02, 0.25),
        "aggressive_prob": _u(rng, 0.02, 0.15),
        "cancel_prob": _u(rng, 0.03, 0.6),
        "max_offset": _i(rng, 1, 8),
        # the rest log-uniform over 1-900 ticks: a wide range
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
        "leg_delay_weights": [0.15, 0.45, 0.4],  # second leg 0/1/2 ticks later
        "size_median": _logn(rng, 10, 0.5),
        "size_sigma": _u(rng, 0.2, 0.6),
        "background": noise_params(rng, rate_scale=1.0),
    }
    if unseen == "hidden":
        p["outside_ratio"] = _u(rng, 0.3, 0.4)
    return p


SPOOF_UNSEEN = ("thin", "huge", "short", "long", "layering")

# Guaranteed spoof variants per test day (SIMULATION.md §3, decision 9). Every test day gets one layering spoofer,
# three of the other four unseen variants (rotating) and one seen spoofer, so the five test days together hold
# layering 5, thin/huge/short 4 each, long 3 and seen 5, whatever the seed. The seen spoofer keeps a same-day
# comparison of seen vs unseen spoofing possible.
TEST_SPOOFERS_MIN = 5


def forced_spoof_variants(day: int) -> list[str | None]:
    k = day - TEST_DAYS.start
    others = SPOOF_UNSEEN[:4]
    return ["layering"] + [others[(3 * k + j) % 4] for j in range(3)] + [None]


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


# ---------------------------------------------------------------------- day

def _sample_counts(rng, split: str) -> dict:
    rings = _i(rng, 2, 4)
    if split == "test":
        # Unseen variant: a 4-account ring (at most 3 in training)
        ring_sizes = [4 if rng.random() < 0.5 else _i(rng, 2, 3) for _ in range(rings)]
    else:
        ring_sizes = [_i(rng, 2, 3) for _ in range(rings)]
    return {
        "market_maker": _i(rng, 2, 3),
        "noise": _i(rng, 120, 180),
        "momentum": _i(rng, 5, 10),
        "large_investor": _i(rng, 2, 3),
        "wash_rings": ring_sizes,
        "spoofer": _i(rng, 3, 5) if split != "test" else max(_i(rng, 3, 5), TEST_SPOOFERS_MIN),
    }


def _ratio(counts: dict) -> tuple[int, int]:
    manip = sum(counts["wash_rings"]) + counts["spoofer"]
    total = manip + counts["market_maker"] + counts["noise"] + counts["momentum"] + counts["large_investor"]
    return manip, total


def sample_day_config(seed: int, day: int, ticks: int = DEFAULT_TICKS) -> dict:
    split = split_of(day)
    rng = rng_for(seed, day, STREAM_CONFIG)

    # If the manipulator account ratio is outside 5-10%, resample from the SAME generator: deterministic
    for attempt in range(1, MAX_ATTEMPTS + 1):
        counts = _sample_counts(rng, split)
        manip, total = _ratio(counts)
        if MANIPULATOR_RATIO[0] <= manip / total <= MANIPULATOR_RATIO[1]:
            break
    else:
        raise RuntimeError(f"Day {day}: no valid ratio found in {MAX_ATTEMPTS} attempts")

    # Account ids: random and shuffled; no relation to trader type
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
    forced = forced_spoof_variants(day) if split == "test" else []
    for i in range(counts["spoofer"]):
        unseen = None
        if i < len(forced):
            unseen = forced[i]               # None = seen
        elif split == "test" and rng.random() < 0.7:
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
