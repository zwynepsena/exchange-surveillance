"""
B3 exploratory analysis (docs/B3-PLAN.md §6). Writes figures and TABLES.md to reports/b3-eda/; the findings are
written up by hand in SUMMARY.md.

Uses train and val only. The test split appears only in the class-balance table (row and label counts); no feature
distribution or score is computed on test before the final B4 evaluation.
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from sklearn.metrics import average_precision_score, roc_auc_score  # noqa: E402

from . import dataset  # noqa: E402
from .features import FEATURE_COLUMNS  # noqa: E402
from .report_util import md_table  # noqa: E402

REPORTS = dataset.REPO_ROOT / "reports" / "b3-eda"
WINDOWS = (60_000, 300_000, 1_800_000)
TYPE_ORDER = ["noise", "market_maker", "momentum", "large_investor", "wash", "spoofer"]


def single_feature_scores(df: pd.DataFrame) -> pd.DataFrame:
    """PR-AUC and direction-free ROC-AUC of each feature alone. NaN is treated as the feature's median."""
    y = df["y"].astype(int).to_numpy()
    out = []
    for f in FEATURE_COLUMNS:
        x = df[f].astype(float)
        x = x.fillna(x.median()).to_numpy()
        if np.all(x == x[0]):
            continue
        auc = roc_auc_score(y, x)
        sign = 1 if auc >= 0.5 else -1
        out.append({"feature": f, "roc_auc": max(auc, 1 - auc), "pr_auc": average_precision_score(y, sign * x),
                    "direction": "high" if sign > 0 else "low"})
    return pd.DataFrame(out).sort_values("pr_auc", ascending=False).reset_index(drop=True)


def class_balance(root: Path) -> pd.DataFrame:
    rows = []
    for w in WINDOWS:
        df = dataset.split_counts(root, w)
        for split, g in df.groupby("split", sort=False):
            rows.append({"window": f"{w // 60_000} min", "split": split, "rows": len(g), "positive": int(g["y"].sum()),
                         "positive_share": g["y"].mean(),
                         **{f"pos_{t}": int((g["y_type"] == t).sum()) for t in ("wash", "spoof", "layering")}})
    return pd.DataFrame(rows)


def leakage_check(df_train: pd.DataFrame, df_val: pd.DataFrame) -> pd.DataFrame:
    """A model that sees only the account id (or only the window position in the day) must be at chance on val."""
    from lightgbm import LGBMClassifier
    rows = []
    day_start = df_train.groupby("day")["window_start"].transform("min")
    day_start_val = df_val.groupby("day")["window_start"].transform("min")
    probes = {
        "account_id": (df_train[["account_id"]], df_val[["account_id"]]),
        "window_in_day": ((df_train["window_start"] - day_start).to_frame("w"),
                          (df_val["window_start"] - day_start_val).to_frame("w")),
    }
    for name, (xt, xv) in probes.items():
        m = LGBMClassifier(n_estimators=200, num_leaves=31, verbose=-1, random_state=0, deterministic=True)
        m.fit(xt, df_train["y"])
        p = m.predict_proba(xv)[:, 1]
        rows.append({"probe": name, "val_roc_auc": roc_auc_score(df_val["y"], p),
                     "val_pr_auc": average_precision_score(df_val["y"], p), "val_prevalence": df_val["y"].mean()})
    return pd.DataFrame(rows)


def _boxplots(df: pd.DataFrame, features: list[str], path: Path) -> None:
    n = len(features)
    cols = 2
    fig, axes = plt.subplots((n + 1) // cols, cols, figsize=(12, 2.6 * ((n + 1) // cols)))
    for ax, f in zip(axes.flat, features):
        groups, labels = [], []
        for t in TYPE_ORDER:
            for pos in (False, True):
                g = df[(df["trader_type"] == t) & (df["y"] == pos)][f].dropna()
                if t in ("wash", "spoofer") or not pos:
                    if len(g):
                        groups.append(g.to_numpy())
                        labels.append(f"{t}{' (episode)' if pos else ''}" if t in ("wash", "spoofer") else t)
        ax.boxplot(groups, vert=False, showfliers=False)
        ax.set_yticks(range(1, len(labels) + 1), labels, fontsize=7)
        ax.set_title(f, fontsize=9)
        ax.tick_params(axis="x", labelsize=7)
    for ax in list(axes.flat)[n:]:
        ax.axis("off")
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


def _correlation(df: pd.DataFrame, path: Path) -> pd.DataFrame:
    corr = df[list(FEATURE_COLUMNS)].astype(float).corr(method="spearman")
    fig, ax = plt.subplots(figsize=(11, 10))
    im = ax.imshow(corr, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(corr)), corr.columns, rotation=90, fontsize=6)
    ax.set_yticks(range(len(corr)), corr.columns, fontsize=6)
    fig.colorbar(im, shrink=0.6)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    pairs = corr.where(np.triu(np.ones(corr.shape, dtype=bool), 1)).stack()
    return pairs[pairs.abs() >= 0.95].rename("spearman").reset_index()


def _episode_timing(root: Path, path: Path) -> pd.DataFrame:
    days = [d for d in dataset.manifest_days(root) if d["split"] in ("train", "val")]
    eps = pd.concat([pd.read_parquet(root / "sim" / "labels" / "episodes" / f"{d['symbol']}.parquet") for d in days])
    eps["duration_s"] = (eps["end_ts"] - eps["start_ts"]) / 1000
    eps = eps.sort_values(["symbol", "episode_id"])
    eps["first_account"] = eps["account_ids"].map(lambda a: int(a[0]))
    eps["gap_s"] = eps.groupby(["symbol", "first_account"])["start_ts"].diff() / 1000
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.2))
    for t in ("spoof", "wash"):
        e = eps[eps["type"] == t]
        axes[0].hist(e["duration_s"], bins=40, alpha=0.6, label=t)
        axes[1].hist(e["gap_s"].dropna(), bins=40, alpha=0.6, label=t)
    axes[0].set_title("episode duration (s)")
    axes[1].set_title("gap between an account's episodes (s)")
    for ax in axes:
        ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return eps.groupby("type")[["duration_s", "gap_s"]].describe(percentiles=[0.5, 0.9]).round(1)


def _md(df: pd.DataFrame, floatfmt: str = ".3f", index: bool = False) -> str:
    return md_table(df, floatfmt, index)


def run(root: Path = dataset.DATA) -> Path:
    REPORTS.mkdir(parents=True, exist_ok=True)
    dfs = {w: dataset.load(root, w) for w in WINDOWS}          # train + val only
    balance = class_balance(root)

    by_window = []
    for w, df in dfs.items():
        s = single_feature_scores(df[df["split"] == "train"])
        s["window"] = f"{w // 60_000} min"
        by_window.append(s)
    scores = pd.concat(by_window)
    window_cmp = scores.groupby("window", sort=False).agg(
        best_pr_auc=("pr_auc", "max"), top5_mean_pr_auc=("pr_auc", lambda s: s.nlargest(5).mean()),
        best_roc_auc=("roc_auc", "max")).reset_index()
    prevalence = {f"{w // 60_000} min": dfs[w].query("split == 'train'")["y"].mean() for w in WINDOWS}
    window_cmp["train_prevalence"] = window_cmp["window"].map(prevalence)
    window_cmp["best_pr_auc_lift"] = window_cmp["best_pr_auc"] / window_cmp["train_prevalence"]

    main = dfs[300_000]
    train, val = main[main["split"] == "train"], main[main["split"] == "val"]
    s5 = scores[scores["window"] == "5 min"].drop(columns="window")
    s5_val = single_feature_scores(val).rename(columns={"roc_auc": "val_roc_auc", "pr_auc": "val_pr_auc"})
    s5 = s5.merge(s5_val[["feature", "val_roc_auc", "val_pr_auc"]], on="feature")
    top = s5["feature"].head(10).tolist()
    _boxplots(train, top, REPORTS / "top_features_by_trader_type.png")
    mm = ["cancel_ratio_qty", "lifetime_median_s", "level_share_max", "side_asymmetry", "cancel_after_fill_share",
          "max_levels_one_side", "cp_herfindahl", "net_to_volume"]
    _boxplots(train, mm, REPORTS / "market_maker_vs_manipulators.png")
    high_corr = _correlation(train, REPORTS / "feature_correlation.png")
    leak = leakage_check(train, val)
    timing = _episode_timing(root, REPORTS / "episode_timing.png")

    text = f"""# B3 — EDA tables

Generated by `uv run surveillance eda` from `data/features/` (train and val only; test appears only in the
class-balance counts). Unit: (day, account, window), episode-based label (docs/B3-PLAN.md §2).

## Class balance

{_md(balance)}

## Window size: single-feature separability on train

Best single-feature PR-AUC per window size, and the lift over the positive rate (a random score has PR-AUC = the
positive rate, so the lift makes window sizes with different positive rates comparable).

{_md(window_cmp)}

## Single features at 5 minutes (train, with val for stability)

ROC-AUC is direction-free (`max(AUC, 1 − AUC)`); `direction` says whether high or low values point to manipulation.

{_md(s5)}

## Near-duplicate features (|Spearman| ≥ 0.95 on train)

{_md(high_corr) if len(high_corr) else "None."}

## Leakage check

Models that see only the account id, or only the window's position in the day, trained on train and scored on val.
Both must be close to chance (ROC-AUC ≈ 0.5, PR-AUC ≈ prevalence).

{_md(leak)}

## Episode timing (train + val)

{_md(timing, '.1f', index=True)}

## Figures

- `top_features_by_trader_type.png`: the ten strongest 5-minute features by trader type (manipulators split into
  windows inside and outside an episode).
- `market_maker_vs_manipulators.png`: the features B1 names for telling market makers from spoofers and wash rings.
- `feature_correlation.png`: Spearman correlation of all features.
- `episode_timing.png`: episode durations and gaps.
"""
    (REPORTS / "TABLES.md").write_text(text)
    scores.to_csv(REPORTS / "single_feature_scores.csv", index=False)
    return REPORTS / "TABLES.md"
