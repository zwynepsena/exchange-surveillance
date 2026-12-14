"""
B4 models (docs/B3-PLAN.md §5): baselines, logistic regression, LightGBM (supervised) and Isolation Forest
(unsupervised).

Protocol:
  * fit on train (days 1-20); choose hyperparameters and the alert threshold on val (days 21-25);
  * selection ends by freezing the model and its threshold to data/models/detector.pkl, with a SHA-256 recorded in
    detector.json;
  * test (days 26-30) is scored only by the explicit `surveillance evaluate --evaluate-test`, which refuses to run
    unless a frozen, hash-verified selection exists, and appends every run to reports/b4/test_runs.jsonl.
"""
from __future__ import annotations

import hashlib
import json
import pickle
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import QuantileTransformer

from . import dataset
from .features import FEATURE_COLUMNS

MODELS_DIR = dataset.DATA / "models"
SEED = 0


# ---------------------------------------------------------------------- scorers

@dataclass
class Scorer:
    """A fitted model with a uniform interface: higher score = more suspicious."""
    name: str
    model: object
    kind: str            # "rule" | "sklearn" | "lgbm" | "iforest"
    params: dict

    def score(self, X: pd.DataFrame) -> np.ndarray:
        if self.kind == "rule":
            return self.model(X)
        if self.kind == "iforest":
            return -self.model.score_samples(X)
        return self.model.predict_proba(X)[:, 1]


def best_single_feature(X: pd.DataFrame, y: pd.Series) -> Scorer:
    """Baseline 1: the single feature with the best PR-AUC on train, NaN → train median."""
    best = None
    for f in FEATURE_COLUMNS:
        x = X[f].fillna(X[f].median())
        sign = 1 if roc_auc_score(y, x) >= 0.5 else -1
        ap = average_precision_score(y, sign * x)
        if best is None or ap > best[0]:
            best = (ap, f, sign, float(X[f].median()))
    _, f, sign, med = best

    def rule(Z: pd.DataFrame, f=f, sign=sign, med=med) -> np.ndarray:
        return sign * Z[f].fillna(med).to_numpy()
    return Scorer(f"single feature: {f}", rule, "rule", {"feature": f, "direction": "high" if sign > 0 else "low"})


B1_RULES = {
    # spoofing / layering (B1 §4-5): cancels most of what it places, holds a large share of a level, cancels on one
    # side and trades on the other
    "spoof": "cancel_ratio_qty >= 0.5 and level_share_max >= 0.5 and side_asymmetry >= 0.7",
    # wash trading (B1 §3): trades concentrated on one counterparty, flat net position, repeated trades
    "wash": "top_cp_share >= 0.5 and net_to_volume <= 0.3 and n_trades >= 4",
}


def b1_rules() -> Scorer:
    """Baseline 2: hand-written rules from the B1 notes; thresholds set by reasoning, not fitted. Score is 0/1."""
    def rule(Z: pd.DataFrame) -> np.ndarray:
        hit = np.zeros(len(Z), dtype=bool)
        for expr in B1_RULES.values():
            hit |= Z.eval(expr).fillna(False).to_numpy(dtype=bool)
        return hit.astype(float)
    return Scorer("B1 rules", rule, "rule", dict(B1_RULES))


def fit_logreg(X, y, Xv, yv) -> tuple[Scorer, list[dict]]:
    trials = []
    best = None
    for C in (0.01, 0.1, 1.0, 10.0):
        m = make_pipeline(SimpleImputer(strategy="median", add_indicator=True),
                          QuantileTransformer(output_distribution="normal", random_state=SEED),
                          LogisticRegression(alpha=1 / C, class_weight="balanced", max_iter=2000))
        m.fit(X, y)
        ap = average_precision_score(yv, m.predict_proba(Xv)[:, 1])
        trials.append({"model": "logreg", "C": C, "val_pr_auc": ap})
        if best is None or ap > best[0]:
            best = (ap, m, {"C": C})
    return Scorer("logistic regression", best[1], "sklearn", best[2]), trials


def fit_lightgbm(X, y, Xv, yv) -> tuple[Scorer, list[dict]]:
    from lightgbm import LGBMClassifier, early_stopping
    trials = []
    best = None
    for num_leaves in (15, 31, 63):
        for min_child in (20, 100):
            for spw in (1.0, 10.0):
                params = dict(num_leaves=num_leaves, min_child_samples=min_child, scale_pos_weight=spw,
                              learning_rate=0.05, n_estimators=2000, subsample=0.8, subsample_freq=1,
                              colsample_bytree=0.8, random_state=SEED, deterministic=True, force_row_wise=True,
                              n_jobs=4, verbose=-1)
                m = LGBMClassifier(**params)
                m.fit(X, y, eval_set=[(Xv, yv)], eval_metric="average_precision",
                      callbacks=[early_stopping(100, verbose=False)])
                ap = average_precision_score(yv, m.predict_proba(Xv)[:, 1])
                chosen = {k: params[k] for k in ("num_leaves", "min_child_samples", "scale_pos_weight")}
                chosen["n_estimators"] = int(m.best_iteration_)
                trials.append({"model": "lightgbm", **chosen, "val_pr_auc": ap})
                if best is None or ap > best[0]:
                    best = (ap, chosen, params)
    # refit on train with the chosen number of trees (no early-stopping state in the frozen model)
    params = dict(best[2], n_estimators=best[1]["n_estimators"])
    m = LGBMClassifier(**params).fit(X, y)
    return Scorer("LightGBM", m, "lgbm", best[1]), trials


def fit_iforest(X) -> Scorer:
    m = make_pipeline(SimpleImputer(strategy="median"),
                      IsolationForest(n_estimators=300, random_state=SEED, n_jobs=4))
    m.fit(X)
    return Scorer("Isolation Forest (unsupervised)", m, "iforest", {"n_estimators": 300})


# ---------------------------------------------------------------------- evaluation

def best_f1_threshold(y: np.ndarray, s: np.ndarray) -> float:
    p, r, t = precision_recall_curve(y, s)
    f1 = 2 * p[:-1] * r[:-1] / np.maximum(p[:-1] + r[:-1], 1e-12)
    return float(t[int(np.argmax(f1))])


def operating_point(df: pd.DataFrame, s: np.ndarray, threshold: float) -> dict:
    y = df["y"].to_numpy(dtype=bool)
    alert = s >= threshold
    tp = int((alert & y).sum())
    return {"precision": tp / max(int(alert.sum()), 1), "recall": tp / max(int(y.sum()), 1),
            "alerts_per_day": alert.sum() / df["day"].nunique(),
            "positives_per_day": y.sum() / df["day"].nunique()}


def summary_row(name: str, df: pd.DataFrame, s: np.ndarray, threshold: float) -> dict:
    y = df["y"].to_numpy(dtype=int)
    return {"model": name, "pr_auc": average_precision_score(y, s), "roc_auc": roc_auc_score(y, s),
            **operating_point(df, s, threshold)}


def recall_by_variant(df: pd.DataFrame, s: np.ndarray, threshold: float) -> pd.DataFrame:
    pos = df[df["y"]].assign(hit=s[df["y"].to_numpy()] >= threshold,
                             acc=lambda d: d["day"].astype(str) + "/" + d["account_id"].astype(str))
    g = pos.groupby(["y_type", "y_variant"]).agg(accounts=("acc", "nunique"), windows=("hit", "size"),
                                                  recall=("hit", "mean"))
    return g.reset_index()


def false_positives_by_type(df: pd.DataFrame, s: np.ndarray, threshold: float) -> pd.DataFrame:
    neg = df[~df["y"]].assign(alert=s[~df["y"].to_numpy()] >= threshold)
    g = neg.groupby("trader_type").agg(negative_windows=("alert", "size"), false_positives=("alert", "sum"),
                                       fp_rate=("alert", "mean"))
    g["share_of_fps"] = g["false_positives"] / max(int(g["false_positives"].sum()), 1)
    return g.reset_index().sort_values("false_positives", ascending=False)


# ---------------------------------------------------------------------- frozen model

FROZEN = MODELS_DIR / "detector.pkl"
FROZEN_META = MODELS_DIR / "detector.json"


class NotFrozen(RuntimeError):
    pass


def model_hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:16]


def save(scorer: Scorer, threshold: float, meta: dict) -> Path:
    """Ends model selection: writes the model + threshold, then the metadata with the model file's hash."""
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    with FROZEN.open("wb") as fh:
        pickle.dump({"scorer": scorer, "threshold": threshold, "features": list(FEATURE_COLUMNS), "meta": meta}, fh)
    FROZEN_META.write_text(json.dumps(
        {"selection_complete": True, "model": scorer.name, "params": scorer.params, "threshold": threshold,
         "features": list(FEATURE_COLUMNS), "sha256_16": model_hash(FROZEN), **meta}, indent=2, default=str))
    return FROZEN


def load(path: Path | None = None) -> dict:
    path = path or FROZEN
    with path.open("rb") as fh:
        return pickle.load(fh)


def load_verified() -> tuple[dict, dict]:
    """The frozen selection, only if it is complete and its file still matches the recorded hash."""
    if not FROZEN.exists() or not FROZEN_META.exists():
        raise NotFrozen("No frozen model: run `surveillance select` (train/val only) first.")
    meta = json.loads(FROZEN_META.read_text())
    if not meta.get("selection_complete"):
        raise NotFrozen("Model selection did not finish (detector.json has no selection_complete).")
    if model_hash(FROZEN) != meta["sha256_16"]:
        raise NotFrozen(f"detector.pkl does not match the hash in detector.json ({meta['sha256_16']}); "
                        "rerun `surveillance select`.")
    frozen = load()
    if frozen["threshold"] != meta["threshold"] or frozen["features"] != list(FEATURE_COLUMNS):
        raise NotFrozen("The frozen model's threshold or feature list differs from detector.json / the current code.")
    return frozen, meta
