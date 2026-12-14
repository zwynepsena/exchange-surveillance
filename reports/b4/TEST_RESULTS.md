# B4 — test results (days 26-30)

> Note: the explanation sentences under "Example alerts" read "Flagged because it 46% of…": a wording bug, fixed in code ("Flagged because: …"). This report was not regenerated, so that there is still a single logged test run.

The frozen model (`LightGBM`, hash `d0bea019d2e3d857`) and its val threshold (0.5356) were scored on test. Baselines are
refit exactly as in `SELECTION.md` and use their own val thresholds. This is run 1 in `test_runs.jsonl`.

## Comparison on test

| model | pr_auc | roc_auc | precision | recall | alerts_per_day | positives_per_day |
|---|---|---|---|---|---|---|
| single feature: rel_size_max | 0.380 | 0.720 | 0.544 | 0.374 | 124.200 | 180.800 |
| B1 rules | 0.053 | 0.541 | 0.098 | 0.146 | 270.600 | 180.800 |
| logistic regression | 0.892 | 0.987 | 0.869 | 0.787 | 163.600 | 180.800 |
| Isolation Forest (unsupervised) | 0.127 | 0.749 | 0.173 | 0.492 | 515.800 | 180.800 |
| LightGBM | 0.978 | 0.998 | 0.959 | 0.916 | 172.600 | 180.800 |

Positive rate on test: 0.046.

## Generalisation: recall by episode type and variant

"seen" variants come from the training distribution; all others were never in train or val
(docs/SIMULATION.md §3). `accounts` counts distinct (day, account) pairs with at least one positive window.

| y_type | y_variant | accounts | windows | recall |
|---|---|---|---|---|
| layering | layering | 5 | 106 | 1.000 |
| spoof | huge | 4 | 81 | 1.000 |
| spoof | long | 3 | 58 | 1.000 |
| spoof | seen | 5 | 99 | 1.000 |
| spoof | short | 4 | 80 | 1.000 |
| spoof | thin | 4 | 79 | 0.962 |
| wash | big_ring | 24 | 253 | 0.834 |
| wash | hidden | 8 | 64 | 0.594 |
| wash | seen | 10 | 84 | 0.940 |

For reference, recall of the seen variants on val at the same threshold:

| y_type | y_variant | accounts | windows | val_recall |
|---|---|---|---|---|
| spoof | seen | 22 | 420 | 0.981 |
| wash | seen | 45 | 427 | 0.906 |

## False positives by trader type

| trader_type | negative_windows | false_positives | fp_rate | share_of_fps |
|---|---|---|---|---|
| noise | 17526 | 24 | 0.001 | 0.686 |
| wash | 155 | 8 | 0.052 | 0.229 |
| spoofer | 46 | 2 | 0.043 | 0.057 |
| momentum | 775 | 1 | 0.001 | 0.029 |
| large_investor | 129 | 0 | 0.000 | 0.000 |
| market_maker | 220 | 0 | 0.000 | 0.000 |

## Market-maker false positives: what drives them (mean SHAP)

No market-maker false positives on test.

## Alerts per day

| day | alerts | positives | true_alerts |
|---|---|---|---|
| 26 | 175 | 182 | 169 |
| 27 | 197 | 198 | 190 |
| 28 | 163 | 173 | 160 |
| 29 | 183 | 208 | 176 |
| 30 | 145 | 143 | 133 |

## Example alerts with their explanation

- **true positive, spoof** (score 1.00, day 29): Account 61183, 11:05-11:10: placed 13 orders, cancelled 5, 10 trades. Flagged because it 46% of its cancels came within 2 s of its own fill on the other side over the last 30 min; cancelled 96% of the quantity it placed over the last 30 min; its largest order was 56.0× the market's typical size.
- **true positive, layering** (score 1.00, day 28): Account 12443, 10:35-10:40: placed 12 orders, cancelled 5, 9 trades. Flagged because it 56% of its cancels came within 2 s of its own fill on the other side over the last 30 min; cancelled 92% of the quantity it placed over the last 30 min; its largest order was 45.4× the market's typical size.
- **true positive, wash** (score 1.00, day 27): Account 98076, 10:45-10:50: placed 5 orders, cancelled 1, 6 trades. Flagged because it 0% of its orders were placed behind the best price; its shortest-lived cancelled order lasted 1.0 s; placed up to 5 orders in a single minute.
- **false positive, noise** (score 0.99, day 26): Account 17805, 10:05-10:10: placed 4 orders, cancelled 2, 7 trades. Flagged because it for one counterparty, trades with this account were 32% of its volume over the last 30 min; its orders made up 100% of their price level (median); its shortest-lived cancelled order lasted 1.0 s.
- **false positive, noise** (score 0.98, day 30): Account 44797, 10:00-10:05: placed 5 orders, cancelled 1, 4 trades. Flagged because it for one counterparty, trades with this account were 32% of its volume over the last 30 min; its orders made up 100% of their price level (median); made 0.20 cancels per order over the last 30 min.
- **false positive, spoofer** (score 0.95, day 29): Account 21827, 11:00-11:05: placed 14 orders, cancelled 4, 21 trades. Flagged because it 29% of its cancels came within 2 s of its own fill on the other side over the last 30 min; cancelled 83% of the quantity it placed over the last 30 min; its largest order was 10.4× the market's typical size.

Figures: `pr_curves_test.png`, `shap_test.png`.
