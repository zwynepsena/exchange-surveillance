# B4 — model selection on val

Fit on train (days 1-20), compared on val (days 21-25). Each model's alert threshold is the one that maximises F1
on val; "alerts/day" counts flagged (account, 5-minute) windows. The B1 rules give a single 0/1 operating point.
Test (days 26-30) is not used here; see `TEST_RESULTS.md`.

## Comparison on val

| model | pr_auc | roc_auc | precision | recall | alerts_per_day | positives_per_day |
|---|---|---|---|---|---|---|
| single feature: rel_size_max | 0.344 | 0.697 | 0.527 | 0.344 | 110.400 | 169.400 |
| B1 rules | 0.055 | 0.555 | 0.104 | 0.182 | 296.800 | 169.400 |
| logistic regression | 0.938 | 0.996 | 0.866 | 0.884 | 173.000 | 169.400 |
| LightGBM | 0.989 | 0.999 | 0.956 | 0.943 | 167.200 | 169.400 |
| Isolation Forest (unsupervised) | 0.106 | 0.764 | 0.152 | 0.440 | 489.200 | 169.400 |

Positive rate on val: 0.044. Isolation Forest never sees labels; its threshold is still set on val labels,
which is the most generous setting for it.

## Hyperparameter search (val PR-AUC)

| model | C | val_pr_auc | num_leaves | min_child_samples | scale_pos_weight | n_estimators |
|---|---|---|---|---|---|---|
| logreg | 0.010 | 0.926 |  |  |  |  |
| logreg | 0.100 | 0.936 |  |  |  |  |
| logreg | 1.000 | 0.938 |  |  |  |  |
| logreg | 10.000 | 0.937 |  |  |  |  |
| lightgbm |  | 0.989 | 15.000 | 20.000 | 1.000 | 446.000 |
| lightgbm |  | 0.989 | 15.000 | 20.000 | 10.000 | 499.000 |
| lightgbm |  | 0.988 | 15.000 | 100.000 | 1.000 | 465.000 |
| lightgbm |  | 0.989 | 15.000 | 100.000 | 10.000 | 665.000 |
| lightgbm |  | 0.988 | 31.000 | 20.000 | 1.000 | 262.000 |
| lightgbm |  | 0.989 | 31.000 | 20.000 | 10.000 | 359.000 |
| lightgbm |  | 0.987 | 31.000 | 100.000 | 1.000 | 262.000 |
| lightgbm |  | 0.989 | 31.000 | 100.000 | 10.000 | 218.000 |
| lightgbm |  | 0.985 | 63.000 | 20.000 | 1.000 | 171.000 |
| lightgbm |  | 0.988 | 63.000 | 20.000 | 10.000 | 228.000 |
| lightgbm |  | 0.987 | 63.000 | 100.000 | 1.000 | 174.000 |
| lightgbm |  | 0.988 | 63.000 | 100.000 | 10.000 | 205.000 |

Chosen: **LightGBM** {"num_leaves": 31, "min_child_samples": 20, "scale_pos_weight": 10.0, "n_estimators": 359}, threshold 0.5356. Frozen to `data/models/detector.pkl`
(hash in `detector.json`).

## LightGBM on val: recall by episode type

| y_type | y_variant | accounts | windows | recall |
|---|---|---|---|---|
| spoof | seen | 22 | 420 | 0.981 |
| wash | seen | 45 | 427 | 0.906 |

## LightGBM on val: false positives by trader type

| trader_type | negative_windows | false_positives | fp_rate | share_of_fps |
|---|---|---|---|---|
| noise | 17185 | 30 | 0.002 | 0.811 |
| wash | 92 | 5 | 0.054 | 0.135 |
| momentum | 727 | 1 | 0.001 | 0.027 |
| spoofer | 60 | 1 | 0.017 | 0.027 |
| large_investor | 141 | 0 | 0.000 | 0.000 |
| market_maker | 330 | 0 | 0.000 | 0.000 |

## What drives market-maker false positives (mean SHAP on those windows)

No market-maker false positives on val.

## Global feature importance (mean |SHAP| on val)

| feature | mean_abs_shap |
|---|---|
| ctx_pair_dependence | 0.723 |
| ctx_cancels_per_order | 0.706 |
| max_orders_1m | 0.664 |
| maker_share | 0.552 |
| behind_best_share | 0.510 |
| lifetime_min_s | 0.502 |
| level_share_median | 0.471 |
| ctx_cancel_after_fill_share | 0.382 |
| pair_dependence | 0.375 |
| rel_size_max | 0.365 |
| ctx_active_windows | 0.327 |
| ctx_volume | 0.327 |
| ctx_cancel_ratio_qty | 0.324 |
| lifetime_median_s | 0.280 |
| ctx_cp_herfindahl | 0.279 |

Figures: `pr_curves_val.png`, `shap_val.png`.
