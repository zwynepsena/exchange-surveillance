"""
Builds the (account, window) table: features from engine-events, labels from the ground-truth files.

Window label (docs/B3-PLAN.md §2, episode-based): a row is positive if the account belongs to an episode whose
[start_ts, end_ts] overlaps the window. Label columns are prefixed `y_` and are for training targets and evaluation
only; `trader_type` and the episode variant exist for error analysis and are never model inputs.

  data/features/w300.parquet   one row per (day, account, window) with an activity in it
"""
from __future__ import annotations

import json
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from marketcore.rawdata import events_path, label_path

from .features import CONTEXT_MS, FEATURE_COLUMNS, WINDOW_MS, build_features

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA = REPO_ROOT / "data"
LABEL_COLUMNS = ("y", "y_type", "y_variant", "trader_type")
SPLITS = ("train", "val", "test")


def manifest_days(root: Path = DATA) -> list[dict]:
    m = json.loads((root / "raw" / "manifest.json").read_text())
    return [{"day": int(k), "symbol": v["symbol"], "split": v["split"]} for k, v in sorted(m["days"].items())]


def window_labels(rows: pd.DataFrame, episodes: pd.DataFrame, accounts: pd.DataFrame, window_ms: int) -> pd.DataFrame:
    """Adds y / y_type / y_variant (episode-based) and trader_type to one day's rows."""
    hits = {}
    for ep in episodes.itertuples():
        first, last = ep.start_ts // window_ms, ep.end_ts // window_ms
        for acc in ep.account_ids:
            for w in range(first, last + 1):
                # if an account has several episodes in one window, keep the first one (same type in practice)
                hits.setdefault((int(acc), w * window_ms), (ep.type, ep.variant))
    keys = list(zip(rows["account_id"], rows["window_start"]))
    found = [hits.get(k) for k in keys]
    out = rows.copy()
    out["y"] = [h is not None for h in found]
    out["y_type"] = [h[0] if h else "none" for h in found]
    out["y_variant"] = [h[1] if h else "none" for h in found]
    types = dict(zip(accounts["account_id"], accounts["trader_type"]))
    out["trader_type"] = out["account_id"].map(types)
    return out


def build_day(day: dict, root: Path = DATA, window_ms: int = WINDOW_MS, context_ms: int = CONTEXT_MS) -> pd.DataFrame:
    events = pq.read_table(events_path(root / "raw", day["day"])).to_pylist()
    rows = pd.DataFrame(build_features(events, window_ms, context_ms))
    episodes = pq.read_table(label_path(root, "episodes", day["symbol"])).to_pandas()
    accounts = pq.read_table(label_path(root, "accounts", day["symbol"])).to_pandas()
    rows = window_labels(rows, episodes, accounts, window_ms)
    rows.insert(0, "split", day["split"])
    rows.insert(0, "day", day["day"])
    return rows


def _build(args):
    return build_day(*args)


def build(root: Path = DATA, window_ms: int = WINDOW_MS, context_ms: int | None = None, workers: int = 6) -> Path:
    context_ms = context_ms or max(CONTEXT_MS, window_ms)
    days = manifest_days(root)
    with ProcessPoolExecutor(workers) as pool:
        parts = list(pool.map(_build, [(d, root, window_ms, context_ms) for d in days]))
    df = pd.concat(parts, ignore_index=True)
    path = feature_path(root, window_ms)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


def feature_path(root: Path = DATA, window_ms: int = WINDOW_MS) -> Path:
    return root / "features" / f"w{window_ms // 1000}.parquet"


def load(root: Path = DATA, window_ms: int = WINDOW_MS, splits=("train", "val"), *,
         include_test: bool = False) -> pd.DataFrame:
    """Train/val by default. Test rows need include_test=True, which only the explicit test evaluation passes."""
    if "test" in splits and not include_test:
        raise PermissionError("Test rows are only loaded by `surveillance evaluate --evaluate-test`.")
    df = pd.read_parquet(feature_path(root, window_ms), filters=[("split", "in", list(splits))])
    return df.reset_index(drop=True)


def split_counts(root: Path = DATA, window_ms: int = WINDOW_MS) -> pd.DataFrame:
    """Row and label counts per split, test included. No feature values are read."""
    return pd.read_parquet(feature_path(root, window_ms), columns=["split", "y", "y_type"])


def xy(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    return df[list(FEATURE_COLUMNS)].astype("float64"), df["y"].astype(int)
