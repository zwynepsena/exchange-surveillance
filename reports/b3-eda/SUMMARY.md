# B3 — EDA findings

Data: 30 simulated days (seed 42), (account, 5-minute window) rows with the episode-based label
([docs/B3-PLAN.md](../../docs/B3-PLAN.md) §2). Everything below uses **train and val only**; test appears only as row
and label counts. All tables: [`TABLES.md`](TABLES.md) (regenerate with `uv run surveillance eda`).

## 1. Class balance

| Split | Rows (5 min) | Positive | Wash | Spoof | Layering |
|---|---|---|---|---|---|
| Train (days 1-20) | 73,051 | 4.6 % | 1,663 | 1,700 | 0 |
| Val (days 21-25) | 19,382 | 4.4 % | 427 | 420 | 0 |
| Test (days 26-30) | 19,755 | 4.6 % | 401 | 397 | 106 |

Layering appears only on test days, as designed (SIMULATION.md, decisions 4 and 9).

## 2. Window size: 5 minutes confirmed

| Window | Best single-feature PR-AUC (train) | Mean of top 5 | Positive rate |
|---|---|---|---|
| 1 min | 0.321 | 0.238 | 0.026 |
| **5 min** | **0.349** | **0.291** | 0.046 |
| 30 min | 0.340 | 0.285 | 0.067 |

5 minutes gives the best absolute PR-AUC for both the best feature and the top five. 1 minute has a higher lift over
its (lower) positive rate but a weaker best feature; 30 minutes is coarser for a reviewer without being stronger.
The 30-minute view still enters the model as trailing context features (`ctx_*`).

## 3. What separates manipulation (single features, train)

Separability depends strongly on the type, so it is shown per type (positives of that type against all negatives,
direction-free ROC-AUC):

| Spoofing | ROC-AUC | Wash trading | ROC-AUC |
|---|---|---|---|
| largest order vs market's typical size (`rel_size_max`) | 0.985 | pair dependence, 30 min (`ctx_pair_dependence`) | 0.84 |
| cancels within 2 s of own fill on the other side | 0.92 | pair dependence, this window | 0.72 |
| shortest lifetime of a cancelled order | 0.85 | shortest lifetime of a cancelled order | 0.69 |
| lifetime of large orders (median) | 0.83 | maker share of volume | 0.65 |

**Spoofing is easy to see in this simulation, mostly through order size.** Spoof orders are 3-6× their price level by
construction, so `rel_size_max` alone nearly separates them. That is a property of the simulator, not a
discovery. It makes the test variants that change exactly this (**thin**: 2-3×; **huge**: 8-10×) and **layering**
(the size spread over 2-4 levels) the real generalisation test in B4.

**Wash trading is hard to see within one window.** In their episode windows wash accounts trade a median of 4 times
with 4 different counterparties (their own background trading included), so plain counterparty concentration is
weak (ROC-AUC ≈ 0.63). The signal appeared only after adding **pair dependence**: the largest share of a
counterparty's *own* volume that was with this account. A ring partner depends on its partner; a market maker,
the usual counterparty of everyone, depends on nobody. This is the graph idea from B1 §3 in its simplest form.

## 4. Market makers, the main look-alike

(`market_maker_vs_manipulators.png`)

- Market makers cancel within 2 s of their own fill on the other side in 20-40 % of their cancels. They re-quote
  after a fill, so the spoofing trace "cancel right after the genuine leg fills" is not unique to spoofers.
- Their cancel ratio (0.3-0.5) sits between noise traders and spoofers in episodes (≈ 0.9).
- What still separates them: market makers quote **both sides** and keep **2-3 levels per side**. Their net
  position is close to 0 and their counterparty concentration is very low. Their orders also live 15-25 s,
  against ~2 s for spoof orders.

## 5. Feature notes

- `level_share_max` is uninformative (≈ 1.0 for everyone): any order that opens a new price level is 100 % of it.
  For the same reason "large order" is defined by share of the **top-3 depth** on its side, not of the level.
- Near-duplicates (|Spearman| ≥ 0.95): counts vs their market shares, `n_trades` vs `n_counterparties`,
  Herfindahl vs top-counterparty share. They are kept; tree models are indifferent and logistic regression is
  regularised.
- Price-impact features carry almost no signal (ROC-AUC ≈ 0.50): momentum traders do not react within 5 s strongly
  enough to move the mid in a way that stands out at window level.

## 6. Leakage check: passed

Models trained on the account id alone, or on the window's position in the day alone, score at chance on val
(ROC-AUC 0.525 and 0.520; PR-AUC 0.048 against a positive rate of 0.044). Account ids are shuffled per day and
episodes are spread over the day, so neither identity nor time of day gives the label away.

## 7. Episode timing (train + val)

Spoof episodes last 2 s (median; p90 4 s) and an account's next one starts 76 s later (median; p90 270 s). Wash
sessions last 41 s (p90 84 s), 381 s apart (median). A 5-minute window therefore usually holds 2-4 spoof cycles, or
one wash session. Within-window wash evidence is thin, which is why the 30-minute context matters for wash.
