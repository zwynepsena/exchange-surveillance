"""
B4: model selection on train/val (`select`) and the test evaluation (`evaluate_test`). Reports go to reports/b4/.

The test evaluation runs only through `surveillance evaluate --evaluate-test`, only for a frozen, hash-verified
selection, and every run is appended to reports/b4/test_runs.jsonl (timestamp, git commit, model hash, metrics).
The README reports the FIRST logged run; later runs stay in the log for anyone to see.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from sklearn.metrics import precision_recall_curve  # noqa: E402

from . import dataset, explain, models  # noqa: E402
from .report_util import git_state, md_table  # noqa: E402

REPORTS = dataset.REPO_ROOT / "reports" / "b4"
TEST_LOG = REPORTS / "test_runs.jsonl"


def _pr_plot(curves: dict[str, tuple[np.ndarray, np.ndarray]], prevalence: float, title: str, path: Path) -> None:
    fig, ax = plt.subplots(figsize=(6, 4.5))
    for name, (y, s) in curves.items():
        p, r, _ = precision_recall_curve(y, s)
        ax.plot(r, p, label=name, lw=1.4)
    ax.axhline(prevalence, color="grey", ls=":", lw=1, label=f"random ({prevalence:.3f})")
    ax.set_xlabel("recall")
    ax.set_ylabel("precision")
    ax.set_title(title)
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


def select(root: Path = dataset.DATA) -> Path:
    """Fits every model on train, compares them on val, freezes the best supervised model with its val threshold."""
    REPORTS.mkdir(parents=True, exist_ok=True)
    df = dataset.load(root, splits=("train", "val"))
    tr, va = df[df["split"] == "train"].reset_index(drop=True), df[df["split"] == "val"].reset_index(drop=True)
    X, y = dataset.xy(tr)
    Xv, yv = dataset.xy(va)

    scorers = [models.best_single_feature(X, y), models.b1_rules()]
    lr, lr_trials = models.fit_logreg(X, y, Xv, yv)
    gbm, gbm_trials = models.fit_lightgbm(X, y, Xv, yv)
    scorers += [lr, gbm, models.fit_iforest(X)]

    rows, curves, thresholds = [], {}, {}
    for sc in scorers:
        s = sc.score(Xv)
        t = 0.5 if sc.name == "B1 rules" else models.best_f1_threshold(yv.to_numpy(), s)
        thresholds[sc.name] = t
        rows.append(models.summary_row(sc.name, va, s, t))
        curves[sc.name] = (yv.to_numpy(), s)
    table = pd.DataFrame(rows)
    _pr_plot(curves, yv.mean(), "val (days 21-25)", REPORTS / "pr_curves_val.png")

    s_gbm = gbm.score(Xv)
    t_gbm = thresholds[gbm.name]
    path = models.save(gbm, t_gbm, {"selected_on": "val", "val_pr_auc": float(table.loc[table.model == gbm.name,
                                                                                         "pr_auc"].iloc[0])})
    fp = models.false_positives_by_type(va, s_gbm, t_gbm)
    rv = models.recall_by_variant(va, s_gbm, t_gbm)
    shap_summary = explain.global_importance(gbm.model, Xv, REPORTS / "shap_val.png")
    mm = explain.false_positive_drivers(gbm.model, va, Xv, s_gbm, t_gbm, "market_maker")

    text = f"""# B4 — model selection on val

Fit on train (days 1-20), compared on val (days 21-25). Each model's alert threshold is the one that maximises F1
on val; "alerts/day" counts flagged (account, 5-minute) windows. The B1 rules give a single 0/1 operating point.
Test (days 26-30) is not used here; see `TEST_RESULTS.md`.

## Comparison on val

{md_table(table)}

Positive rate on val: {yv.mean():.3f}. Isolation Forest never sees labels; its threshold is still set on val labels,
which is the most generous setting for it.

## Hyperparameter search (val PR-AUC)

{md_table(pd.DataFrame(lr_trials + gbm_trials))}

Chosen: **{gbm.name}** {json.dumps(gbm.params)}, threshold {t_gbm:.4f}. Frozen to `data/models/detector.pkl`
(hash in `detector.json`).

## LightGBM on val: recall by episode type

{md_table(rv)}

## LightGBM on val: false positives by trader type

{md_table(fp)}

## What drives market-maker false positives (mean SHAP on those windows)

{md_table(mm) if mm is not None else "No market-maker false positives on val."}

## Global feature importance (mean |SHAP| on val)

{md_table(shap_summary.head(15))}

Figures: `pr_curves_val.png`, `shap_val.png`.
"""
    (REPORTS / "SELECTION.md").write_text(text)
    return path


def evaluate_val(root: Path = dataset.DATA) -> pd.DataFrame:
    """For debugging: the frozen model on val only (the numbers `select` chose it on)."""
    frozen, meta = models.load_verified()
    va = dataset.load(root, splits=("val",))
    Xv, _ = dataset.xy(va)
    return pd.DataFrame([models.summary_row(frozen["scorer"].name, va, frozen["scorer"].score(Xv),
                                            frozen["threshold"])])


def _previous_runs() -> list[dict]:
    if not TEST_LOG.exists():
        return []
    return [json.loads(line) for line in TEST_LOG.read_text().splitlines() if line.strip()]


def evaluate_test(root: Path = dataset.DATA) -> Path:
    """Scores the frozen selection on test and appends the run to the test log. Only via --evaluate-test."""
    frozen, meta = models.load_verified()          # refuses unless selection finished and the hash matches
    h = meta["sha256_16"]
    git_at_start = git_state(dataset.REPO_ROOT)    # before this run writes its own report files
    previous = _previous_runs()

    full = dataset.load(root, splits=("train", "val", "test"), include_test=True)
    tr = full[full["split"] == "train"].reset_index(drop=True)
    va = full[full["split"] == "val"].reset_index(drop=True)
    te = full[full["split"] == "test"].reset_index(drop=True)
    X, y = dataset.xy(tr)
    Xv, yv = dataset.xy(va)
    Xt, yt = dataset.xy(te)
    gbm, t = frozen["scorer"], frozen["threshold"]

    # baselines, refit exactly as in select() (deterministic), scored on test with their val thresholds
    baselines = [models.best_single_feature(X, y), models.b1_rules(), models.fit_logreg(X, y, Xv, yv)[0],
                 models.fit_iforest(X)]
    rows, curves = [], {}
    for sc in baselines + [gbm]:
        thr = t if sc is gbm else (0.5 if sc.name == "B1 rules"
                                   else models.best_f1_threshold(yv.to_numpy(), sc.score(Xv)))
        s = sc.score(Xt)
        rows.append(models.summary_row(sc.name, te, s, thr))
        curves[sc.name] = (yt.to_numpy(), s)
    REPORTS.mkdir(parents=True, exist_ok=True)
    _pr_plot(curves, yt.mean(), "test (days 26-30)", REPORTS / "pr_curves_test.png")

    s = gbm.score(Xt)
    rv = models.recall_by_variant(te, s, t)
    rv_val = models.recall_by_variant(va, gbm.score(Xv), t).rename(columns={"recall": "val_recall"})
    fp = models.false_positives_by_type(te, s, t)
    per_day = te.assign(alert=s >= t).groupby("day").agg(alerts=("alert", "sum"), positives=("y", "sum"),
                                                         true_alerts=("alert", lambda a: int((a & te.loc[a.index, "y"]).sum())))
    mm = explain.false_positive_drivers(gbm.model, te, Xt, s, t, "market_maker")
    explain.global_importance(gbm.model, Xt, REPORTS / "shap_test.png")
    examples = explain.example_alerts(gbm.model, te, Xt, s, t, n=6)
    pd.DataFrame(rows).to_csv(REPORTS / "test_metrics.csv", index=False)

    data_manifest = json.loads((root / "raw" / "manifest.json").read_text())
    run = {
        "run": len(previous) + 1,
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "git": git_at_start,
        "model": gbm.name, "model_sha256_16": h, "threshold": t, "params": meta.get("params"),
        "same_model_as_first_run": (previous[0]["model_sha256_16"] == h) if previous else True,
        "data": {"seed": data_manifest.get("seed"), "generated_from_commit": data_manifest.get("git", {}).get("commit"),
                 "created_at": data_manifest.get("created_at")},
        "metrics": rows,
        "recall_by_variant": rv.to_dict(orient="records"),
        "alerts_per_day": per_day.reset_index().to_dict(orient="records"),
    }
    with TEST_LOG.open("a") as fh:
        fh.write(json.dumps(run, default=float) + "\n")

    log_note = (f"This is run {run['run']} in `test_runs.jsonl`."
                + ("" if not previous else f" The first run was on {previous[0]['timestamp']} with model "
                   f"`{previous[0]['model_sha256_16']}`; the README reports that one."))
    text = f"""# B4 — test results (days 26-30)

The frozen model (`{gbm.name}`, hash `{h}`) and its val threshold ({t:.4f}) were scored on test. Baselines are
refit exactly as in `SELECTION.md` and use their own val thresholds. {log_note}

## Comparison on test

{md_table(pd.DataFrame(rows))}

Positive rate on test: {yt.mean():.3f}.

## Generalisation: recall by episode type and variant

"seen" variants come from the training distribution; all others were never in train or val
(docs/SIMULATION.md §3). `accounts` counts distinct (day, account) pairs with at least one positive window.

{md_table(rv)}

For reference, recall of the seen variants on val at the same threshold:

{md_table(rv_val)}

## False positives by trader type

{md_table(fp)}

## Market-maker false positives: what drives them (mean SHAP)

{md_table(mm) if mm is not None else "No market-maker false positives on test."}

## Alerts per day

{md_table(per_day.reset_index(), ".0f")}

## Example alerts with their explanation

{chr(10).join(f"- {e}" for e in examples)}

Figures: `pr_curves_test.png`, `shap_test.png`.
"""
    (REPORTS / "TEST_RESULTS.md").write_text(text)
    return REPORTS / "TEST_RESULTS.md"


def ablation(root: Path = dataset.DATA) -> Path:
    """Train/val only: the frozen LightGBM configuration refit without its strongest features (ranked by mean |SHAP|
    on val), to show the score does not hang on one feature. No hyperparameter search, no test data."""
    from lightgbm import LGBMClassifier
    from sklearn.metrics import average_precision_score

    frozen, meta = models.load_verified()
    df = dataset.load(root, splits=("train", "val"))
    tr, va = df[df["split"] == "train"], df[df["split"] == "val"]
    X, y = dataset.xy(tr)
    Xv, yv = dataset.xy(va)
    params = frozen["scorer"].model.get_params()
    imp = explain.global_importance(frozen["scorer"].model, Xv, REPORTS / "shap_val.png")
    gain = pd.Series(frozen["scorer"].model.booster_.feature_importance("gain"), index=X.columns)
    ranked = imp["feature"].tolist()

    rows = []
    for name, drop in [("all features", []), ("without top 1", ranked[:1]), ("without top 3", ranked[:3]),
                       ("without top 5", ranked[:5]), ("without top 10", ranked[:10])]:
        keep = [c for c in X.columns if c not in drop]
        m = LGBMClassifier(**params).fit(X[keep], y)
        rows.append({"model": name, "dropped": ", ".join(drop) or "-", "features": len(keep),
                     "val_pr_auc": average_precision_score(yv, m.predict_proba(Xv[keep])[:, 1])})
    top = imp.head(10).assign(gain_share=lambda d: d["feature"].map(gain / gain.sum()))
    text = f"""# B4 — ablation on val (train/val only)

The frozen LightGBM configuration ({json.dumps(meta['params'])}) refit on train without its strongest features,
ranked by mean |SHAP| on val. PR-AUC on val; positive rate {yv.mean():.3f}.

{md_table(pd.DataFrame(rows))}

## Top 10 features (mean |SHAP| on val, and share of total split gain)

{md_table(top)}
"""
    (REPORTS / "ABLATION.md").write_text(text)
    return REPORTS / "ABLATION.md"
