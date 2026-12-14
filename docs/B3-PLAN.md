# B3 — Features, labels and baseline detection: plan

Status: **approved** (decisions in §7). The numbers in §2-3 come from the first 30-day dataset (seed 42, commit 0bf5f05); the test days were later regenerated with guaranteed variant counts (SIMULATION.md, decision 9), and train/val did not change.

---

## 1. Inputs

B3 reads only files, never Kafka (see [SIMULATION.md §5](SIMULATION.md)):

- `data/raw/events/day=NNN/` — engine-events. **The only source of features.**
- `data/sim/labels/{accounts,episodes,orders_labels}/` — used only to build the target and for evaluation and error analysis.
- `data/sim/days/SIM-DNNN/config.yaml` — only `day_start_ms` and `split`, for window boundaries and the split.

Each day is its own symbol and its own book, so every step runs per day and days never mix.

---

## 2. Label unit and window label

**Unit:** (day, account, window). Windows are tumbling and aligned to `day_start_ms`. A row exists only if the account had at least one event of its own in the window: an order accepted or rejected, a cancel, or a trade as maker or taker. Accounts that are silent in a window are not rows.

**Two candidate definitions:**

- **(A) Order-based.** The window is positive if the account placed at least one order with `is_manipulative = true` (role `spoof` or `wash_leg`) in it.
- **(B) Episode-based.** The window is positive if the account belongs to an episode (`episodes.account_ids`) whose `[start_ts, end_ts]` overlaps the window.

**Decision: (B), episode-based (approved).** Reasons:

1. **It labels the whole manipulation act.** An episode's `start_ts`/`end_ts` covers every command that belongs to it: the spoof orders, the genuine leg, and the cancels that end the cycle. With (A), a window that holds only the *cancellation* of spoof orders is negative, because the cancel is not a new order. But the cancel right after the genuine leg fills is exactly the signal described in B1 §4. With (B) that window is positive.
2. **The spoofer's genuine legs are always inside a positive window**, as you asked. The genuine leg is part of its episode by construction.
3. **It is a superset of (A).** Every manipulative order has an `episode_id`, and its `ts` lies inside that episode (checked: 0 exceptions). So (B) never drops a window that (A) would mark positive.
4. **The cost is small.** On the real data, (B) adds 90 windows over (A) at 1 minute, 19 at 5 minutes and 0 at 30 minutes. For the same reason, an account's background noise orders during an episode also fall in a positive window. That is acceptable, because the label is about the account's behaviour in that window, not about single orders.

Order-level `is_manipulative` keeps its meaning (`spoof_genuine_leg` = false). It is used only for order-level diagnostics, never as the B3 target.

---

## 3. Window sizes

| Window | Rows (train / val / test) | Positive share |
|---|---|---|
| 1 min | 249k / 67k / 62k | 2.3-2.7 % |
| **5 min** | **73k / 19k / 18k** | **4.3-4.6 %** |
| 30 min | 14k / 3.7k / 3.5k | 6.6-7.1 % |

(Rows here count only windows in which the account placed an order. Counting cancels and trades too will add a few rows.)

**Proposal: the label unit is the 5-minute window, plus trailing context features at 1 minute and 30 minutes.**

- **Why 5 minutes:** spoof episodes last about 2 s (layering about 4 s) and repeat every 60-200 s. Wash sessions last about 42 s (median; p90 83 s). A 5-minute window holds several spoof cycles or at least one whole wash session, so ratio features are not dominated by a single order. A 30-minute alert would be too coarse for a reviewer, and a day has only about 3-4 such windows per account.
- **Context features:**
  - The same features computed over the **trailing** 30 minutes (window end − 30 min … window end).
  - The **maximum** of the 1-minute values within the 5-minute window, to catch short bursts.
  - Trailing only: an alert at the end of a window may use only what happened before it.

The 1-minute and 30-minute units also get a quick comparison in the EDA (single-feature PR-AUC), so the choice is backed by numbers rather than only by this reasoning.

---

## 4. Features (from engine-events only)

All features are computed per (account, window). The book at the time an order is placed comes from the shared `BookView` (decision 5). Pump & dump was not simulated, so its features (taker concentration, position reversal) are left out.

| Group | Features | Targets (B1 §7) |
|---|---|---|
| Activity | orders, cancels, trades, volume; share of the day's orders | scale; context only |
| Cancel behaviour | cancel ratio (quantity and count); share of orders cancelled with no fill; bulk cancels (≥2 cancels from the same account on the same side within 100 ms) | spoof, layering |
| Lifetime | median and min resting time; median lifetime of the account's **largest** orders (top quartile by size) | spoof |
| Size vs book | order size ÷ level depth at placement (median, max); share of top-N depth held by the account | spoof, layering |
| Placement | distance to the best price in ticks; number of distinct price levels on the same side held at the same time (max) | layering |
| Side asymmetry | cancelled volume on one side vs executed volume on the other; time from own fill to cancel on the opposite side | spoof |
| Counterparties | Herfindahl index of counterparties; share of volume with the top counterparty; reciprocity (A→B and B→A within the window) | wash |
| Position | \|net position\| ÷ volume; round trips with the same counterparty | wash |
| Engine traces | `SELF_TRADE_PREVENTION` cancels | wash |
| Price impact | change in the mid price around the account's large orders (before vs after N s) | spoof |

**Never used as features:** account id, `clientOrderId`, `orderId`, `sequence`, any label file, the reference price, trader type. As a leakage check, a model that sees only the account id must score at chance on val.

Graph features (cycles, communities) are left to B4.

---

## 5. Train / val / test

- **Train:** D001-D020. **Val:** D021-D025. **Test:** D026-D030.
- **No row-level shuffling across days.** Cross-validation inside train uses day-grouped folds (GroupKFold over days).
- **Val is for model choice, hyperparameters and the alert threshold.**
- **Test is opened once**, at the end, with everything frozen. This is enforced in code:
  - test rows load only with an explicit `include_test=True`, which only the test evaluation passes; debugging uses train/val only;
  - the test evaluation runs only via `surveillance evaluate --evaluate-test`, and only if model selection has finished and frozen the model and threshold to `data/models/detector.pkl` with a SHA-256 in `detector.json` that still matches;
  - every test evaluation is appended to `reports/b4/test_runs.jsonl` (timestamp, git commit, model hash, metrics). The README reports the **first** logged run.
- **Models, in order:**
  1. Single-feature rules (e.g. cancel ratio), as the baseline the rest must beat.
  2. Logistic regression on scaled features.
  3. Gradient-boosted trees: scikit-learn `HistGradientBoostingClassifier`, which needs no extra native dependency.
  4. Class imbalance (about 4.5 % positive) is handled with class weights, not resampling.
- **Metrics:**
  - PR-AUC (primary).
  - Recall at a fixed alert budget: alerts per day, threshold chosen on val.
  - Recall **per episode type and variant**: wash seen / big_ring / hidden; spoof seen / thin / huge / short / long; layering.
  - False positives broken down by `trader_type`; the key one is the market maker.

---

## 6. EDA outputs (before any model)

A script, `surveillance/eda.py`, writes to `reports/b3-eda/`:

1. **Class balance** per split and per window size (the table in §3, recomputed with full activity).
2. **Single-feature PR-AUC and ROC-AUC** for every feature, per split, for the 1-, 5- and 30-minute units. This backs the window choice and shows which features carry the signal.
3. **Feature distributions by trader type** (box plots) for the ten strongest features. The market maker against the spoofer is the important panel.
4. **Correlation matrix** of the features, to drop near-duplicates.
5. **Leakage check:** an account-id-only model and a sequence-only model on val must be at chance.
6. **Episode timing:** episode durations and gaps per type, to confirm the window choice.
7. A short `reports/b3-eda/SUMMARY.md` with the findings, linked from the README.

---

## 7. Decisions

1. **Layering sample size:** only one account on one test day did layering in the first dataset. The test days were regenerated with guaranteed variant counts (SIMULATION.md, decision 9) before any model existed.
2. **Code location:** detection code is a separate package, `surveillance`, next to `marketsim` in the same uv project. It never imports `marketsim`, which makes it obvious that the detector cannot touch simulator internals; a test enforces this. The book view, the only code both need, moves to a neutral package, `marketcore`, that both import.
3. **Dependencies:** `pandas`, `scikit-learn`, `matplotlib`, `lightgbm`, `shap`, `streamlit`.
4. **Window unit:** 5 minutes as proposed, to be confirmed by EDA output 2.
