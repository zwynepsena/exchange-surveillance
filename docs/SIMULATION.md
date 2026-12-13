# B2 — Labelled market simulation: design

Status: **approved** (decisions in §8). The **[proposal]** and **[decision needed]** markers from the earlier draft have been removed; the decisions made are written into the relevant sections.

---

## 1. Overall flow

```
  config.yaml (per day, seeded)
        │
        ▼
 ┌──────────── sim (Python) ────────────┐        orders (key = SIM-D001)
 │ tick t:                              │ ─────────────────────────────────►  Java engine
 │  1. reference price step (random walk)│                                    (a separate book per symbol)
 │  2. each trader decides              │ ◄─────────────────────────────────
 │  3. send commands in seeded order    │        engine-events
 │  4. wait for all results (lockstep)  │
 │  5. update the book view             │
 └──────────────┬───────────────────────┘
                ▼
   labels/: accounts, episodes, orders_labels (Parquet)  ── NEVER go to Kafka
```

### Lockstep: same seed = same data

In each tick the simulation:

1. Sends the commands. The order of traders within a tick is **shuffled with the seed every tick.** A fixed order (for example market makers always first) would show up in the engine's `sequence` numbers, and the model could learn the trader type from the order. The shuffle is seeded, so determinism is kept.
2. Waits until the results of the commands arrive:
   - For each `NewOrder`, an `OrderAccepted` or `OrderRejected` with a matching `clientOrderId`.
   - For each `Cancel`, an `OrderCancelled(USER_REQUESTED)` or `CancelRejected` with a matching `orderId`. Cancel commands carry no `clientOrderId`, but the `orderId` of the cancelled order was already learned when that order was accepted.
3. Only then moves on to the next tick.

The engine is deterministic, and all commands for a symbol go through a single partition. Trader decisions also depend only on the results of earlier ticks and on seeded random numbers. So the same `config.yaml` produces **exactly the same** commands and events on every run. A test checks this (§7).

### How traders see the market

The simulation reads `engine-events` and keeps a **book view** for each symbol:
- `OrderRested` adds,
- `TradeExecuted` reduces the maker's quantity,
- `OrderCancelled` with reason `USER_REQUESTED` removes.

Traders read best prices, depth, the last trade price and their own open orders from this view. This code is a separate module (`sim/book_view.py`). Feature extraction in B3 uses the same module, so "the book at the moment the order was placed" is computed the same way on both sides.

**Requirement:** Features in B3 are computed **only from `engine-events`**. The simulation's internal state (trader type, reference price, intent) is never used as a feature. The label files are read only to produce the target variable and the evaluation.

### Time

- **1 tick = 1 second** of simulated time.
- A command's time: `day_start + tick × 1000 + index within the tick`, in milliseconds. The index within the tick keeps order timestamps from colliding.
- 50,000 commands means about 7-8 commands per tick on average. That is about 6,500 ticks, a trading day of **about 1.8 hours**. The 1, 5 and 30 minute windows suggested in B1 fit into this.

### Reference price

The reference price is a simple random walk:

```
ref[t+1] = ref[t] + round(N(0, σ))   // in ticks
```

The starting value is 10,000: since 1 tick = 0.01 TRY, that is 100.00 TRY. σ is drawn at random per day, which gives a mix of "calm days" and "volatile days".

Only normal traders see the reference price. Momentum traders and manipulators use the book view and recent trades instead.

---

## 2. Traders

| Type | Count / day | Behaviour (summary) | What it looks like in the data (B1) |
|---|---|---|---|
| Market maker | 2-3 | Quotes on several levels on both sides of the reference price. Shifts its prices as its inventory grows. Cancels and re-places its orders when the reference price changes. | High cancel ratio, short lifetime, **two-sided and symmetric**. The innocent look-alike of spoofing and layering. |
| Noise trader | 120-180 | At random intervals places small limit orders at reference price ± a few ticks; occasional market orders and cancels. | Background |
| Momentum trader | 5-10 | Watches the price trend of the last N trades and places aggressive orders in the trend's direction. | The side that "falls for" spoofing; the buyer that follows a pump & dump |
| Large investor | 2-3 | Builds a large one-sided target position over the day in slices (TWAP-like). | One-sided pressure, large orders. The innocent look-alike of the "large order" feature of spoofing. |
| **Wash-trading ring** | 2-4 rings × 2-4 accounts | Accounts in the ring take turns selling to each other. An order placed by one is taken right away by another. Prices stay near the reference and the net position near zero. A set share of its trading is with outsiders. | B1 §3 |
| **Spoofer** | 3-5 (test days: 5) | Cycle: places a large spoof order on one side → its small genuine order on the other side fills or times out → cancels the spoof order. | B1 §4 |

Account ids are **shuffled with the seed** per day. Otherwise manipulators would always cluster at low or high ids and the model would learn the id. The account id is never used as a feature.

### Manipulator ratio (5-10%)

With the counts in the first draft, the manipulator ratio came out at 10-35%. So the number of noise traders was raised to **120-180**. If a sampled day configuration falls outside 5-10%, the configuration is **resampled.** Resampling uses the same random generator derived from the day's seed, so the same seed always gives the same configuration. The number of attempts is written to `config.yaml`.

**Manipulative order ratio (1-3%):** It is computed as:

```
manipulative order ratio = (spoof orders + wash legs) / total NewOrders in the day
```

The manipulators' order rates are tuned to hit this ratio, and it is shown in the day report. The spoofer's small genuine order on the other side is kept as a separate role in the labels but is **not counted** in this ratio. That order is innocent on its own; its meaning only shows within the sequence.

---

## 3. Manipulator parameters and unseen variants

Each manipulator's parameters are drawn at random from their range in the day configuration. Test days deliberately include values and forms **never seen in training**:

| Parameter | Training and validation | Test (unseen) |
|---|---|---|
| Wash ring size | 2-3 accounts | **4 accounts** |
| Wash: share of trading with outsiders | 0-20% | **30-40%** (a better-hidden ring) |
| Spoof size / level depth | 3-6× | 2-3× (subtler) and 8-10× |
| Spoof order lifetime | 2-5 ticks | 1 tick and 8-12 ticks |
| Spoof level count | 1 level | **2-4 levels = layering** |

Layering appears only on test days, as an unseen variant of spoofing. It is **reported separately** in B4: can a model that learned single-level spoofing catch multi-level layering?

**Guaranteed variant counts on test days (decision 9).** In the first dataset each test spoofer drew its variant at random (70% unseen, one of five), and only **one** account on one day did layering, so a per-variant result would have rested on one or two accounts. Since then, each test day has exactly 5 spoofers with a fixed variant mix: one **layering** spoofer, three of the other four unseen variants in rotation, and one **seen** spoofer. Across the 5 test days that gives layering 5, thin 4, huge 4, short 4, long 3 and seen 5 accounts, for any seed. The seen spoofer keeps a same-day comparison of seen against unseen spoofing possible. Wash-ring variants are unchanged. Train and validation sampling is unchanged; a test checks that the day 1-25 configs are byte-identical to the earlier ones. **This decision was made before any model had seen the test set:** no B3 code existed yet, and the test days had only been inspected for label and episode counts.

Validation days come from the same distribution as training; hyperparameters are chosen on them. Test days are opened only for the final evaluation.

---

## 4. Days and symbols

- **30 days:** `SIM-D001` … `SIM-D020` training, `SIM-D021` … `SIM-D025` validation, `SIM-D026` … `SIM-D030` test.
- **Each day is a separate symbol, so it has its own book.** A day's open orders do not carry over to the next day.
- Since the data is split by day, windows of the same day never land in different sets, so there is no leakage (PLAN.md, critical point 7).
- Each day's seed is derived from the master seed with numpy `SeedSequence([master_seed, day, stream])`. A single day can be regenerated independently of the others.

### Engine change: multiple symbols

The engine used to run for a single symbol and skip commands for other symbols. The decision: **one process, one engine per symbol.**
- `KafkaCommandConsumer` creates a new `MatchingEngine` and book for a symbol when that symbol's first command arrives.
- Everything runs on one thread. Each engine sees only its own symbol's commands, in order, so determinism is kept.
- The consumer group name does not depend on the symbol: `matching-engine`.
- **There is no symbol filter in production.** Two processes with different filters in the same group would silently lose each other's symbols through "skip + commit". The process handles all symbols. If symbols ever need to be split across processes, that must be done with partition ownership (subscribe + rebalance). The filter exists only in tests, to keep tests apart in the shared Kafka container (package-private).
- **Symbol ↔ partition:** determinism relies on all commands for a symbol coming from one partition, so the simulator uses key = symbol (and `enable.idempotence=true`). The engine remembers the partition where it first saw each symbol. If the same symbol shows up on a different partition, it stops without committing.

**Multiple partitions:** The rule "don't publish events up to the committed offset" and the rule "don't commit before replay is finished" work **per partition**. One partition may have finished replay while another has not. A separate test checks this.

`orderId`s start at 1 per symbol, so the join key in B3 is `(symbol, accountId, clientOrderId)`.

---

## 5. Outputs

Only commands go to Kafka. Labels are written to a set of files:

```
data/
├── raw/events/day=001/part-0.parquet         # the day's engine-events (in engine order, with Kafka partition/offset)
├── raw/manifest.json                         # git commit, per-day seed + config, counts, generation time, acceptance result
├── sim/days/SIM-D001/config.yaml             # seed, split, counts, every sampled parameter
├── sim/days/SIM-D001/report.yaml             # day report (§7)
└── sim/labels/{accounts,episodes,orders_labels}/SIM-D001.parquet
```

**B3 reads only these files, never Kafka.** Labels are one file per day (so days can be regenerated independently); each folder is read as a single table: `pyarrow.dataset.dataset("data/sim/labels/orders_labels")`. `marketsim verify` checks, from the files alone, the manifest counts and that the label ↔ event join is 1:1.

| File | Rows | Columns |
|---|---|---|
| `accounts` | day × account | `symbol`, `account_id`, `trader_type` (`market_maker` / `noise` / `momentum` / `large_investor` / `wash` / `spoofer`), `is_manipulator`, `group_id` (wash ring; empty for others), `params` (JSON) |
| `episodes` | manipulation episode | `symbol`, `episode_id`, `type` (`wash` / `spoof` / `layering`), `account_ids` (list), `start_ts`, `end_ts`, `variant` (`seen` / `unseen`), `params` (JSON) |
| `orders_labels` | every order the simulation sends | `symbol`, `account_id`, `client_order_id`, `tick`, `ts`, `trader_type`, `is_manipulative`, `role` (`normal` / `spoof` / `spoof_genuine_leg` / `wash_leg`), `episode_id` (may be empty) |

**Window labels are derived in B3.** For example, the answer to "did this account take part in an episode in this 5-minute window?" comes from the `episodes` and `orders_labels` files.

`clientOrderId` is **seeded random and meaningless**: a 16-character hex string (for example `9f2c41ab07de5513`). It carries no day, account, trader type or order information; otherwise the model could read that information from the id. Uniqueness within the day is checked. The simulation does not send duplicate orders; duplicate detection is the engine's job.

The `data/` folder is not added to git. The data can always be regenerated from the `config.yaml` files; the README gives the command.

---

## 6. Technical

- **Location:** `sim/`. Python 3.12, `pyproject.toml` with `uv` or `pip`.
- **Dependencies:** `confluent-kafka`, `numpy`, `pyarrow`, `pyyaml`.
- Prices and quantities are always kept as Python `int`, never converted to float (decision 10). The code has a check that prevents a NumPy value not converted to `int` from being written to JSON.
- **Python reference engine (`engine_ref.py`):** A Python copy of the Java engine. Only for tests and fast parameter tuning (`--engine local`, about 2 s per day). B3's data always comes from the Java engine through Kafka. A Kafka test checks that both engines produce exactly the same events for the same commands.
- **End of a tick in lockstep:** there is no extra "barrier" message. Each command's last event is recognisable (OrderRejected, the last TradeExecuted that fills the taker, OrderRested, a SELF_TRADE_PREVENTION / NO_LIQUIDITY cancel, a cancel result). Once all of a tick's commands are finished, all of its events have been received.
- **Kafka producer:** key is always the symbol, `enable.idempotence=true`, `acks=all`.
- **A symbol is used once:** the engine keeps a symbol's book and seen `clientOrderId`s permanently. The simulator knows in advance the `orderId` the engine will give each `NewOrder` and checks every result. If the first `orderId` is not 1, the symbol was used before and the day stops immediately. To regenerate: `docker compose down -v`. Tests use `SIM-T…` symbols; B3 should read only `SIM-D…` symbols.
- **Measured run time:** about 16 ms per tick, about 1.7 minutes per day, about 50 minutes for 30 days.
- **Earlier estimate:** In lockstep each tick takes one round trip. With the producer's `linger` time and the consumer's poll, that is about 10-30 ms. About 6,500 ticks per day means **1-3 minutes** per day and **half an hour to 1.5 hours** for 30 days. Since days are separate symbols, they can be run in parallel if needed.

---

## 7. Acceptance criteria

1. **Determinism:** When the same day is generated twice, the commands sent to `orders` and the events received must be exactly the same. This is an automated test.
2. **Day report:** A short report is produced for each day, and the ratios must be in the target range:
   - command and trade counts,
   - average spread,
   - how closely the last trade price tracks the reference price,
   - manipulator account ratio (target 5-10%),
   - manipulative order ratio (target 1-3%),
   - rejected order ratio.
3. **Label integrity:** For every order in `orders_labels` there must be exactly one `OrderAccepted` or `OrderRejected` from the engine. This verifies the join guarantee of decision 13.
4. **Do the innocent look-alikes really look alike?** The market makers' cancel ratio must be of the same order as the spoofers'. Otherwise the model learns the easy rule "cancels a lot = manipulator". This check shows in the day report.
5. **The simulation must not be too easy.** For each single per-account feature, the **standalone AUC** for separating manipulators from normal accounts is computed. Features: cancel ratio, average order size, time resting in the book (median), order rate.
   - Features are computed **only from `engine-events`**.
   - The AUC is direction-free: `max(AUC, 1 − AUC)`.
   - If any feature **exceeds 0.95**, the simulation is too easy. The parameters that give that feature away on its own are tuned.
   - **Formal acceptance (decided):** The AUC is computed with all days of each split (train / val / test) pooled and must not exceed 0.95. A single day's AUC (noisy, with 10-17 manipulators per day) only shows up as a **warning** in the day report. The result is written to `manifest.json`.

---

## 8. Decisions

| # | Topic | Decision |
|---|---|---|
| 0 | Simulation style | Tick-based lockstep; same seed = same data. Reference price is a random walk. |
| 1 | Multiple symbols | One process, one engine per symbol. Replay and commit per partition; a test checks this. |
| 2 | Manipulator ratio | 120-180 noise traders. If the ratio is outside 5-10%, deterministic resampling from the day's seed. |
| 3 | Tick | 1 tick = 1 s. Trader order within a tick is shuffled with the seed every tick. |
| 4 | Layering | Test days only; reported separately in B4. |
| 5 | Book module | Shared (`sim/book_view.py`). B3 features are computed only from `engine-events`. |
| 6 | Identifiers | Account ids shuffled with the seed. `clientOrderId` seeded random and meaningless. |
| 7 | Join key | `(symbol, accountId, clientOrderId)` |
| 8 | Difficulty check | Single-feature AUC must not exceed 0.95 (acceptance criterion 5): pooled AUC per split is the formal measure, per-day AUC is only a warning. |
| 9 | Test-day variants | Each test day: 5 spoofers = layering + 3 rotating unseen variants + 1 seen. Totals: layering 5, thin/huge/short 4, long 3, seen 5. Train/val unchanged. Decided before any model saw the test set. |
