"""
Explanations (B5): SHAP values of the LightGBM model, turned into sentences a reviewer can check against the data.

An alert's reasons are the features that pushed its score up the most (largest positive SHAP values). Each feature
has a sentence template that states the measured value, never the model's internals, e.g.
"cancelled 96% of the quantity it placed". Used by the B4 reports and by the live detector.
"""
from __future__ import annotations

import datetime as dt
import math
from pathlib import Path
from zoneinfo import ZoneInfo

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

TZ = ZoneInfo("Europe/Istanbul")
CTX = "over the last 30 min"

TEMPLATES = {
    "n_orders": "placed {v:.0f} orders",
    "n_cancels": "cancelled {v:.0f} orders",
    "n_trades": "took part in {v:.0f} trades",
    "volume": "traded {v:.0f} shares",
    "order_share": "sent {p} of all orders in the market",
    "cancel_share": "made {p} of all cancels in the market",
    "volume_share": "accounted for {p} of the market's volume",
    "market_order_share": "{p} of its orders were market orders",
    "maker_share": "was the resting side in {p} of its volume",
    "n_counterparties": "traded with {v:.0f} different accounts",
    "stp_cancels": "had {v:.0f} orders stopped by self-trade prevention",
    "rejected": "had {v:.0f} orders rejected",
    "lifetime_median_s": "its cancelled orders lived {v:.1f} s (median)",
    "lifetime_min_s": "its shortest-lived cancelled order lasted {v:.1f} s",
    "large_lifetime_median_s": "its large orders (≥ half the top-3 depth) were cancelled after {v:.1f} s (median)",
    "level_share_median": "its orders made up {p} of their price level (median)",
    "level_share_max": "one order made up {p} of its price level",
    "depth_share_max": "one order made up {p} of the top-3 depth on its side",
    "rel_size_median": "its orders were {v:.1f}× the market's typical size (median)",
    "rel_size_max": "its largest order was {v:.1f}× the market's typical size",
    "dist_best_median": "its orders sat {v:.1f} ticks from the best price (median)",
    "behind_best_share": "{p} of its orders were placed behind the best price",
    "max_levels_one_side": "held orders on {v:.0f} price levels of one side at once",
    "impact_median": "the mid price moved {v:+.1f} ticks in the direction of its large orders within 5 s (median)",
    "impact_max": "the mid price moved up to {v:+.1f} ticks in the direction of its large orders within 5 s",
    "max_orders_1m": "placed up to {v:.0f} orders in a single minute",
    "max_cancels_1m": "cancelled up to {v:.0f} orders in a single minute",
    "cancel_ratio_qty": "cancelled {p} of the quantity it placed",
    "cancels_per_order": "made {v:.2f} cancels per order",
    "unfilled_cancel_share": "{p} of its cancelled orders never traded",
    "bulk_cancel_share": "{p} of its cancels came in bursts (within 100 ms on the same side)",
    "cancel_after_fill_share": "{p} of its cancels came within 2 s of its own fill on the other side",
    "side_asymmetry": "cancelled on one side while trading on the other ({p} of its volume pairs)",
    "cp_herfindahl": "its volume was concentrated on few counterparties (Herfindahl {v:.2f})",
    "top_cp_share": "{p} of its volume was with a single counterparty",
    "reciprocal_cp_share": "both bought from and sold to {p} of its counterparties",
    "net_to_volume": "its net position was only {p} of its volume",
    "roundtrip_share": "{p} of its volume was bought from and sold back to the same counterparties",
    "top_cp_trades": "traded {v:.0f} times with the same counterparty",
    "pair_dependence": "for one counterparty, trades with this account were {p} of that counterparty's volume",
    "ctx_pair_dependence": "for one counterparty, trades with this account were {p} of its volume " + CTX,
    "ctx_n_orders": "placed {v:.0f} orders " + CTX,
    "ctx_volume": "traded {v:.0f} shares " + CTX,
    "ctx_active_windows": "was active in {v:.0f} of the last six 5-minute windows",
}
for _f in ("cancel_ratio_qty", "cancels_per_order", "unfilled_cancel_share", "bulk_cancel_share",
           "cancel_after_fill_share", "side_asymmetry", "cp_herfindahl", "top_cp_share", "reciprocal_cp_share",
           "net_to_volume", "roundtrip_share", "top_cp_trades"):
    TEMPLATES[f"ctx_{_f}"] = TEMPLATES[_f] + " " + CTX


def sentence(feature: str, value: float) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return f"{feature} was missing"
    tpl = TEMPLATES.get(feature, feature + " = {v:.3g}")
    return tpl.format(v=value, p=f"{value:.0%}")


def window_label(window_start_ms: int, window_ms: int = 300_000) -> str:
    a = dt.datetime.fromtimestamp(window_start_ms / 1000, TZ)
    b = dt.datetime.fromtimestamp((window_start_ms + window_ms) / 1000, TZ)
    return f"{a:%H:%M}-{b:%H:%M}"


class Explainer:
    def __init__(self, model):
        import shap
        self._explainer = shap.TreeExplainer(model)

    def shap_values(self, X: pd.DataFrame) -> np.ndarray:
        import warnings
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="LightGBM binary classifier with TreeExplainer")
            v = self._explainer.shap_values(X)
        if isinstance(v, list):          # older shap: one array per class
            v = v[1]
        return np.asarray(v)

    def reasons(self, x: pd.Series, shap_row: np.ndarray, k: int = 3) -> list[dict]:
        order = np.argsort(-shap_row)
        out = []
        for i in order[:k]:
            if shap_row[i] <= 0:
                break
            f = x.index[i]
            out.append({"feature": f, "value": None if pd.isna(x.iloc[i]) else float(x.iloc[i]),
                        "shap": float(shap_row[i]), "text": sentence(f, x.iloc[i])})
        return out


def describe(account_id: int, window_start: int, x: pd.Series, reasons: list[dict]) -> str:
    head = (f"Account {account_id}, {window_label(window_start)}: placed {x['n_orders']:.0f} orders, "
            f"cancelled {x['n_cancels']:.0f}, {x['n_trades']:.0f} trades.")
    if not reasons:
        return head
    return head + " Flagged because it " + "; ".join(r["text"] for r in reasons) + "."


# ---------------------------------------------------------------------- report helpers

def global_importance(model, X: pd.DataFrame, path: Path, max_rows: int = 20_000) -> pd.DataFrame:
    sample = X.sample(min(len(X), max_rows), random_state=0)
    v = Explainer(model).shap_values(sample)
    imp = pd.DataFrame({"feature": X.columns, "mean_abs_shap": np.abs(v).mean(axis=0)})
    imp = imp.sort_values("mean_abs_shap", ascending=False).reset_index(drop=True)
    top = imp.head(20)[::-1]
    fig, ax = plt.subplots(figsize=(7, 6))
    ax.barh(top["feature"], top["mean_abs_shap"])
    ax.set_xlabel("mean |SHAP| (log-odds)")
    ax.tick_params(axis="y", labelsize=7)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return imp


def false_positive_drivers(model, df: pd.DataFrame, X: pd.DataFrame, s: np.ndarray, threshold: float,
                           trader_type: str, k: int = 8) -> pd.DataFrame | None:
    mask = (~df["y"].to_numpy()) & (s >= threshold) & (df["trader_type"].to_numpy() == trader_type)
    if not mask.any():
        return None
    v = Explainer(model).shap_values(X[mask])
    others = (~df["y"].to_numpy()) & (df["trader_type"].to_numpy() == trader_type) & (s < threshold)
    out = pd.DataFrame({"feature": X.columns, "mean_shap": v.mean(axis=0),
                        "value_in_false_positives": X[mask].median().to_numpy(),
                        "value_in_other_windows": X[others].median().to_numpy()})
    out = out.sort_values("mean_shap", ascending=False).head(k).reset_index(drop=True)
    out.attrs["n"] = int(mask.sum())
    return out


def example_alerts(model, df: pd.DataFrame, X: pd.DataFrame, s: np.ndarray, threshold: float, n: int = 6) -> list[str]:
    """The highest-scoring alert of each episode type, plus the highest-scoring false positives."""
    ex = Explainer(model)
    alert = s >= threshold
    picks = []
    for t in ("spoof", "layering", "wash"):
        idx = np.where(alert & (df["y_type"].to_numpy() == t))[0]
        if len(idx):
            picks.append((int(idx[np.argmax(s[idx])]), f"true positive, {t}"))
    idx = np.where(alert & ~df["y"].to_numpy())[0]
    for i in idx[np.argsort(-s[idx])][: max(0, n - len(picks))]:
        picks.append((int(i), f"false positive, {df['trader_type'].iloc[i]}"))
    out = []
    for i, tag in picks:
        x = X.iloc[i]
        reasons = ex.reasons(x, ex.shap_values(X.iloc[[i]])[0])
        r = df.iloc[i]
        out.append(f"**{tag}** (score {s[i]:.2f}, day {r['day']}): {describe(r['account_id'], r['window_start'], x, reasons)}")
    return out
