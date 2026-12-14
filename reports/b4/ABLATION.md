# B4 — ablation on val (train/val only)

The frozen LightGBM configuration ({"num_leaves": 31, "min_child_samples": 20, "scale_pos_weight": 10.0, "n_estimators": 359}) refit on train without its strongest features,
ranked by mean |SHAP| on val. PR-AUC on val; positive rate 0.044.

| model | dropped | features | val_pr_auc |
|---|---|---|---|
| all features | - | 56 | 0.989 |
| without top 1 | ctx_pair_dependence | 55 | 0.978 |
| without top 3 | ctx_pair_dependence, ctx_cancels_per_order, max_orders_1m | 53 | 0.970 |
| without top 5 | ctx_pair_dependence, ctx_cancels_per_order, max_orders_1m, maker_share, behind_best_share | 51 | 0.962 |
| without top 10 | ctx_pair_dependence, ctx_cancels_per_order, max_orders_1m, maker_share, behind_best_share, lifetime_min_s, level_share_median, ctx_cancel_after_fill_share, pair_dependence, rel_size_max | 46 | 0.926 |

## Top 10 features (mean |SHAP| on val, and share of total split gain)

| feature | mean_abs_shap | gain_share |
|---|---|---|
| ctx_pair_dependence | 0.723 | 0.093 |
| ctx_cancels_per_order | 0.706 | 0.024 |
| max_orders_1m | 0.664 | 0.012 |
| maker_share | 0.552 | 0.035 |
| behind_best_share | 0.510 | 0.183 |
| lifetime_min_s | 0.502 | 0.068 |
| level_share_median | 0.471 | 0.029 |
| ctx_cancel_after_fill_share | 0.382 | 0.071 |
| pair_dependence | 0.375 | 0.010 |
| rel_size_max | 0.365 | 0.023 |
