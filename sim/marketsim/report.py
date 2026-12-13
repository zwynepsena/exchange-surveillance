"""
Day report and acceptance checks (SIMULATION.md §7).

Features are computed ONLY from engine-events (decision 5). Labels (account type, manipulator or not) are read only
to provide the target variable and the grouping.
"""
from __future__ import annotations

from collections import Counter, defaultdict

import numpy as np

FEATURES = ("cancel_ratio", "mean_order_size", "median_resting_ms", "orders_per_hour")
AUC_LIMIT = 0.95
# Formal acceptance (decided): the AUC computed over ALL days of a split combined must be ≤ AUC_LIMIT.
# A single day's AUC (noisy with 10-17 manipulators) is only a WARNING.


# ---------------------------------------------------------------------- account features from events

def account_features(events: list[dict], day_end_ms: int) -> dict[int, dict]:
    """Single features per account, from events only. Accounts that sent no orders are not in the result."""
    account_of: dict[int, int] = {}
    sizes: dict[int, list[int]] = defaultdict(list)
    cancels: Counter[int] = Counter()
    rested_at: dict[int, int] = {}
    remaining: dict[int, int] = {}
    resting_ms: dict[int, list[int]] = defaultdict(list)
    first_ts = None

    def close(oid: int, ts: int) -> None:
        resting_ms[account_of[oid]].append(ts - rested_at.pop(oid))
        remaining.pop(oid, None)

    for e in events:
        t = e["type"]
        if first_ts is None:
            first_ts = e["timestamp"]
        if t == "OrderAccepted":
            account_of[e["orderId"]] = e["accountId"]
            sizes[e["accountId"]].append(e["quantity"])
        elif t == "OrderRested":
            rested_at[e["orderId"]] = e["timestamp"]
            remaining[e["orderId"]] = e["remainingQuantity"]
        elif t == "TradeExecuted":
            m = e["makerOrderId"]
            if m in remaining:
                remaining[m] -= e["quantity"]
                if remaining[m] == 0:
                    close(m, e["timestamp"])
        elif t == "OrderCancelled" and e["reason"] == "USER_REQUESTED":
            cancels[account_of[e["orderId"]]] += 1
            if e["orderId"] in rested_at:
                close(e["orderId"], e["timestamp"])
    for oid in list(rested_at):              # still in the book at the end of the day
        close(oid, day_end_ms)

    hours = max(1e-9, (day_end_ms - (first_ts or day_end_ms)) / 3_600_000)
    out = {}
    for acc, s in sizes.items():
        rest = resting_ms.get(acc)
        out[acc] = {
            "orders": len(s),
            "cancel_ratio": cancels[acc] / len(s),
            "mean_order_size": float(np.mean(s)),
            "median_resting_ms": float(np.median(rest)) if rest else 0.0,
            "orders_per_hour": len(s) / hours,
        }
    return out


def auc(positive: list[float], negative: list[float]) -> float:
    """Mann-Whitney AUC; ties get the average rank. NOT direction-free (see separability)."""
    if not positive or not negative:
        return float("nan")
    values = np.asarray(list(positive) + list(negative), dtype=float)
    order = values.argsort(kind="mergesort")
    ranks = np.empty(len(values))
    sorted_vals = values[order]
    i = 0
    while i < len(values):
        j = i
        while j + 1 < len(values) and sorted_vals[j + 1] == sorted_vals[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2 + 1
        i = j + 1
    n_pos, n_neg = len(positive), len(negative)
    return float((ranks[:n_pos].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def pooled_separability(samples: list[tuple[dict[int, dict], set[int]]]) -> dict[str, float]:
    """Single-feature AUC over the (features, manipulators) pairs of several days combined."""
    merged, manip = {}, set()
    for i, (feats, m) in enumerate(samples):
        for acc, f in feats.items():
            merged[(i, acc)] = f
        manip |= {(i, a) for a in m}
    return separability(merged, manip)


def separability(features: dict, manipulators: set) -> dict[str, float]:
    """max(AUC, 1 − AUC) per feature: how well does it alone separate manipulators from normal accounts?"""
    out = {}
    for f in FEATURES:
        pos = [v[f] for a, v in features.items() if a in manipulators]
        neg = [v[f] for a, v in features.items() if a not in manipulators]
        a = auc(pos, neg)
        out[f] = round(max(a, 1 - a), 4)
    return out


# ---------------------------------------------------------------------- label integrity

def label_integrity(events: list[dict], order_labels: list[dict]) -> list[str]:
    """Every labelled order must have EXACTLY one OrderAccepted or OrderRejected from the engine (decision 13)."""
    results: Counter[tuple] = Counter()
    for e in events:
        if e["type"] in ("OrderAccepted", "OrderRejected"):
            results[(e["symbol"], e["accountId"], e["clientOrderId"])] += 1
    problems = []
    labelled = set()
    for row in order_labels:
        key = (row["symbol"], row["account_id"], row["client_order_id"])
        labelled.add(key)
        if results[key] != 1:
            problems.append(f"{key}: {results[key]} results")
    for key in results.keys() - labelled:
        problems.append(f"{key}: no label")
    return problems


# ---------------------------------------------------------------------- day report

def day_report(result) -> dict:
    cfg = result.config
    events, labels = result.events, result.order_labels
    day_end_ms = cfg["day_start_ms"] + cfg["ticks"] * 1000
    types = Counter(e["type"] for e in events)
    new_orders = sum(1 for c in result.commands if c["type"] == "NewOrder")

    kind_of = {a["account_id"]: a["trader_type"] for a in result.accounts}
    manipulators = {a["account_id"] for a in result.accounts if a["is_manipulator"]}
    feats = account_features(events, day_end_ms)

    by_kind_orders: Counter[str] = Counter()
    by_kind_cancels: Counter[str] = Counter()
    for acc, f in feats.items():
        by_kind_orders[kind_of[acc]] += f["orders"]
        by_kind_cancels[kind_of[acc]] += round(f["cancel_ratio"] * f["orders"])

    spreads = [s for s in result.spreads if s is not None]
    # How closely the last trade price tracks the reference: |last trade − reference| at the end of each tick
    gaps = []
    last = None
    trades_by_tick = {}
    for e in events:
        if e["type"] == "TradeExecuted":
            trades_by_tick[(e["timestamp"] - cfg["day_start_ms"]) // 1000] = e["price"]
    for tick, ref in enumerate(result.ref_prices):
        last = trades_by_tick.get(tick, last)
        if last is not None:
            gaps.append(abs(last - ref))

    sep = separability(feats, manipulators)
    integrity = label_integrity(events, labels)
    return {
        "symbol": cfg["symbol"],
        "split": cfg["split"],
        "commands": len(result.commands),
        "new_orders": new_orders,
        "trades": types["TradeExecuted"],
        "avg_spread_ticks": round(float(np.mean(spreads)), 3) if spreads else None,
        "ticks_without_two_sided_book": sum(1 for s in result.spreads if s is None),
        "ref_tracking_mean_abs_ticks": round(float(np.mean(gaps)), 2) if gaps else None,
        "ref_tracking_p95_abs_ticks": round(float(np.percentile(gaps, 95)), 2) if gaps else None,
        "manipulator_account_ratio": round(len(manipulators) / len(result.accounts), 4),
        "manipulative_order_ratio": round(sum(1 for r in labels if r["is_manipulative"]) / max(1, new_orders), 4),
        "reject_ratio": round(types["OrderRejected"] / max(1, new_orders), 4),
        "cancel_ratio_by_type": {k: round(by_kind_cancels[k] / by_kind_orders[k], 3)
                                 for k in sorted(by_kind_orders)},
        "episodes": dict(Counter(e["type"] for e in result.episodes)),
        "single_feature_auc": sep,
        "auc_warning": any(v > AUC_LIMIT for v in sep.values()),
        "label_integrity_problems": len(integrity),
    }
