# Matching Engine + Kafka + Market Surveillance

A price-time priority **order matching engine** in Java, connected to **Kafka** as an event-sourced system, and a **market-surveillance** module in Python that detects manipulation (wash trading, spoofing, layering) in the engine's output, live, with a reason for every alert.

The project shows two things side by side:

1. **Engineering:** a deterministic, well-tested matching engine. Kafka is its command journal, and the engine survives crashes by replaying that journal.
2. **Data science:** a simulator produces labelled market activity, and a detection model learns to separate manipulators from legitimate traders who look like them, such as market makers.

**All market data in this project is simulated.** No real exchange data, accounts or trades are used; the traders, their orders and the manipulation labels all come from the simulator in [`sim/`](sim/).

![Surveillance panel replaying test day SIM-D030](docs/img/panel.png)
*The surveillance panel replaying a simulated test day: price on top, one row per flagged account below (green correct alert, orange false alarm, purple missed episode window).*

**Status:** the engine (part A), the Kafka integration (part K) and surveillance (part B) are complete, and part D (array order book, JMH benchmark) is done apart from snapshots; see the [results](#results-test-days-first-logged-run) and the [Roadmap](#roadmap).

Built with AI coding assistants; architecture, design decisions and evaluation protocol are my own.

---

## Architecture

```
 ┌──────────────────── Python (part B) ────────────────────┐
 │  Simulated traders: normal + manipulators (labelled)    │
 └──────────────────────────┬──────────────────────────────┘
                            │ commands (JSON), key = symbol
                            ▼
                 ┌─────────────────────┐
                 │ Kafka topic: orders │  ← durable, ordered command log = the journal
                 └──────────┬──────────┘    (retention.ms = -1, never deleted)
                            ▼
 ┌─────────────────────── Java ───────────────────────────┐
 │  KafkaCommandConsumer   (single thread per symbol)     │
 │        │                                               │
 │        ▼                                               │
 │  MatchingEngine ──► OrderBook (array indexed by price, │
 │        │                       FIFO list per level)    │
 │        ▼                                               │
 │  KafkaEventPublisher   (implements EventListener)      │
 └────────────────────────┬───────────────────────────────┘
                          ▼
               ┌────────────────────────────┐
               │ Kafka topic: engine-events │  ← accepted / rejected / trade /
               └────────────┬───────────────┘    rested / cancelled
                            ▼
 ┌──────────────────── Python (part B) ────────────────────┐
 │  Surveillance: features → LightGBM → alerts (+ reasons) │ ──► Kafka topic: alerts ──► Streamlit panel
 └─────────────────────────────────────────────────────────┘
```

The engine core (`engine`, `book`, `model`, `command`, `event` packages) has **no dependency on Kafka or JSON**. It emits events through the one-method `EventListener` interface: tests record them in a list, and in production `KafkaEventPublisher` writes them to Kafka. All Kafka code lives in `com.exchange.engine.kafka`.

### Project layout

```
src/main/java/com/exchange/engine/
├── MatchingEngine.java          matching, validation, self-trade prevention, duplicate detection
├── book/                        OrderBook interface, ArrayOrderBook (default), TreeMapOrderBook (reference)
├── model/                       Order, Side, OrderType
├── command/                     NewOrderCommand, CancelCommand (sealed EngineCommand)
├── event/                       OrderAccepted, TradeExecuted, ... (sealed EngineEvent)
└── kafka/                       JsonCodec, KafkaCommandConsumer, KafkaEventPublisher, EngineApp
sim/                             one uv project, three packages
├── marketsim/                   B2: labelled market simulator (traders, lockstep driver, export)
├── marketcore/                  shared: book view rebuilt from events, command format, raw-data layout
└── surveillance/                B3-B5: features, models, explanations, live detector, panel (+ Trade page)
                                 (never imports marketsim; a test enforces it)
docs/
├── PLAN.md                      full plan and decision log (Turkish, personal planning doc)
├── B1-MANIPULATION.md           manipulation types and their traces in our data
├── SIMULATION.md                design of the labelled market simulation (B2)
└── B3-PLAN.md                   window labels, features, splits, test-set protocol (B3-B5)
reports/
├── b3-eda/                      EDA findings (SUMMARY.md) and figures
└── b4/                          model selection (SELECTION.md), test results, test_runs.jsonl
docker-compose.yml               local Kafka (KRaft) + topics (orders, engine-events, alerts) + Kafka UI
```

---

## Running it

**Requirements:** JDK 21, Maven 3.9+, and Docker (for Kafka and the integration tests).

```bash
# 1. Start Kafka (single broker, KRaft mode), create the topics, start Kafka UI
docker compose up -d                 # Kafka UI: http://localhost:8080

# 2. Run the tests
mvn test                             # unit tests (no Docker needed)
mvn verify                           # + integration tests against real Kafka (Testcontainers)

# 3. Run the engine against local Kafka (Ctrl+C stops it cleanly)
mvn -q compile exec:exec             # env: KAFKA_BOOTSTRAP (localhost:9092), ORDER_BOOK (array | treemap)
```

To send an order by hand:

```bash
echo 'BTC-TRY|{"v":1,"type":"NewOrder","symbol":"BTC-TRY","timestamp":1700000000000,"accountId":1,"clientOrderId":"demo-1","side":"BUY","orderType":"LIMIT","price":10000000,"quantity":5}' \
  | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
      --topic orders --property parse.key=true --property key.separator='|'
```

The resulting events show up in the `engine-events` topic in Kafka UI.

`docker compose down -v` deletes **all** data, including the journal. The engine replays the journal on every start, so only do this when you want a fresh market.

### Market simulator (B2)

A Python simulator in [`sim/`](sim/) drives the Java engine through Kafka in lockstep and writes labels (which accounts and orders are manipulative) to Parquet. The labels never go to Kafka. Requires [uv](https://docs.astral.sh/uv/) and Python 3.12. Design: [`docs/SIMULATION.md`](docs/SIMULATION.md).

```bash
cd sim && uv sync
uv run pytest                                          # unit tests, no Kafka needed
MARKETSIM_KAFKA=localhost:9092 uv run pytest -m kafka  # needs Kafka + a running engine
```

#### Regenerating the dataset

The dataset is not in git (`data/` is ignored); it is fully reproducible from the seed. Each symbol can be generated only once per Kafka journal, so start from an empty one:

```bash
docker compose down -v && docker compose up -d       # fresh Kafka (deletes the journal!)
mvn -q compile exec:exec                             # terminal 1: the engine
cd sim && caffeinate -i uv run marketsim generate --seed 42 --days 1-30   # terminal 2: ~50 min
uv run marketsim verify                              # manifest ↔ Parquet counts, label ↔ event join is 1:1
```

Output (all under `data/`):

| Path | Contents |
|---|---|
| `raw/events/day=NNN/part-0.parquet` | the day's `engine-events`, in engine order, with their Kafka partition and offset |
| `raw/manifest.json` | git commit, per-day seed and full config, event and command counts, generation time, acceptance result |
| `sim/labels/{accounts,episodes,orders_labels}/SIM-DNNN.parquet` | ground truth; join to events on `(symbol, accountId, clientOrderId)` |
| `sim/days/SIM-DNNN/{config.yaml,report.yaml}` | the day's config (a day can be regenerated alone with `marketsim run <config.yaml>`) and its report |

**The detector (B3-B4) reads only these files, never Kafka.** For fast parameter tuning without Kafka, `--engine local` runs the same simulation on a Python copy of the engine and writes to `data/local/`; that data is not used for training.

#### Why Kafka is pinned to 4.0.2

The first full 30-day run (on Kafka 4.0.0) stopped during day 13. The broker's group coordinator hit [KAFKA-19888](https://issues.apache.org/jira/browse/KAFKA-19888): after the clock stepped backwards (common inside Docker's VM on a Mac), it tried to record a negative queue time in a metrics histogram and threw. From then on it answered every offset commit with an "unknown server error", and only a broker restart clears that state. The engine did what it is designed to do: it does not commit what it cannot confirm, so it stopped, and nothing was lost (a restart replays from the last commit). The half-generated day, however, had already used up its symbol in the journal. So we pinned the broker, in `docker-compose.yml` and in the Testcontainers ITs, to **4.0.2**, the smallest upgrade containing the fix (also in 4.1.2 and 4.2.0), and regenerated all 30 days from an empty journal. The engine's stop-on-commit-failure behaviour was deliberately left unchanged.

### Market surveillance (B3-B5)

The detector lives in [`sim/surveillance/`](sim/surveillance/). It reads only `data/raw` (engine-events) for features. The label files are read only for targets and evaluation. Design and protocol: [`docs/B3-PLAN.md`](docs/B3-PLAN.md).

```bash
cd sim
uv run surveillance build                     # features + window labels → data/features/ (~1 min)
uv run surveillance eda                       # B3: reports/b3-eda/ (train/val only)
uv run surveillance select                    # B4: fit on train, choose on val, freeze model + threshold (~25 min)
uv run surveillance evaluate                  # the frozen model on val (debugging)
uv run surveillance evaluate --evaluate-test  # the test evaluation; appended to reports/b4/test_runs.jsonl
uv run surveillance live --symbol-prefix LIVE-   # B5: engine-events → alerts topic, live
uv run surveillance panel                     # B5: Streamlit panel (replay a day, follow Kafka live, or trade by hand)
```

#### Live demo: trade by hand

```bash
docker compose up -d                  # Kafka (+ Kafka UI on :8080)
mvn -q compile exec:exec              # the engine, in its own terminal; it replays the journal first
cd sim && uv run surveillance panel   # open http://localhost:8501 and pick "Trade (demo)" in the sidebar
```

The Trade page sends orders to the `orders` topic with key = symbol, exactly like the simulator. It never calls the engine directly, so every manual order is in the journal and survives a replay. Each order gets a random UUID as its `clientOrderId`. The page shows the top 10 bid and ask levels and the symbol's recent engine events, newest first, both rebuilt from `engine-events` with the shared book view. That makes the engine's rules visible:

- **Partial fill and maker price:** sell 10 @ 100.00, then buy 4 @ 100.50. The trade is at 100.00, and 6 stay on the book.
- **Self-trade prevention:** send a MARKET buy from the account that owns the ask. The remainder is cancelled and the resting order is kept.
- **Duplicate rejection:** "Resend last order" reuses the last `clientOrderId`. The engine rejects it with `DUPLICATE_CLIENT_ORDER_ID`.

The default symbol is `DEMO-BTC-TRY`. Simulator symbols (`SIM-*`, `LIVE-*`) are refused, so the simulated days stay reproducible. If Kafka is down, the page says so. If the engine is not running, orders are still journalled, the page warns that no answer came, and the engine processes the orders when it starts.

#### Live detection

For a live demo, run the engine and `surveillance live --symbol-prefix LIVE-`. Then simulate a day under an unused symbol into a separate data root, e.g. a copy of `data/sim/days/SIM-D021/config.yaml` with `symbol: LIVE-D021`: `uv run marketsim run <that config> --root ../data/live-demo`. Alerts appear on the `alerts` topic (and in the panel's Live mode) as each 5-minute window closes. They are identical to scoring the same day offline (checked: 47 of 47).

- **Unit:** (account, 5-minute window). A window is positive if it overlaps one of the account's manipulation episodes. So a spoofer's genuine order, innocent on its own, falls inside a positive window.
- **Features:** 56 per window, all from engine-events, computed by a streaming `FeatureBuilder` that the live detector reuses unchanged. They cover cancel behaviour, order lifetimes, size against the book, placement, side asymmetry, counterparties, round trips, and pair dependence (how much of a counterparty's own volume was with this account). Trailing 30-minute versions are included.
- **Test-set protocol, enforced in code:**
  - The data loader refuses test rows unless asked explicitly.
  - `--evaluate-test` runs only for a frozen model whose SHA-256 still matches, and every run is appended to `reports/b4/test_runs.jsonl`.
  - The test days' variant mix was fixed before any model existed (SIMULATION.md, decision 9).

#### Results (test days, first logged run)

Run 1 in [`reports/b4/test_runs.jsonl`](reports/b4/test_runs.jsonl): LightGBM `d0bea019d2e3d857` at commit `b33d380`, 2026-12-14. The model and threshold were chosen on val (days 21-25); test is days 26-30. Details: [`reports/b4/TEST_RESULTS.md`](reports/b4/TEST_RESULTS.md).

| Model | PR-AUC | Precision | Recall | Alerts/day |
|---|---|---|---|---|
| **LightGBM** (val PR-AUC 0.989) | **0.978** | 0.959 | 0.916 | 173 (181 positive windows/day) |
| Logistic regression | 0.892 | 0.869 | 0.787 | 164 |
| Best single feature (largest order vs typical size) | 0.380 | 0.544 | 0.374 | 124 |
| Isolation Forest (unsupervised) | 0.127 | 0.173 | 0.492 | 516 |
| Hand-written rules from B1 | 0.053 | 0.098 | 0.146 | 271 |

**Recall by variant on test, generalisation:** variants other than "seen" never appeared in train or val.

| Spoofing | Recall | Wash trading | Recall |
|---|---|---|---|
| seen | 1.00 | seen | 0.94 |
| thin (smaller spoof orders) | 0.96 | big ring (4 accounts) | 0.83 |
| huge / short / long | 1.00 | **hidden** (trades more with outsiders) | **0.59** |
| **layering** (2-4 levels, 5 accounts) | **1.00** | | |

**Market makers**, the main look-alike, got **0 false alerts** on test (220 windows); 24 of the 35 test false positives were noise traders.

**How to read these numbers:**
- Spoofing in this simulator is blatant: spoof orders are 3-6× their price level, and order size alone nearly separates them.
- Wash trading is the hard case. A ring that also trades with outsiders is caught in only 59 % of its windows.
- Every alert carries its reasons, as SHAP values translated into sentences about measured behaviour. Example: "cancelled 96% of the quantity it placed over the last 30 min; its largest order was 56.0× the market's typical size".

#### Why the scores are high (and why they are not leakage)

Steps 1-3 use train and val only; step 4 quotes the single logged test run. Details: [`reports/b4/SELECTION.md`](reports/b4/SELECTION.md), [`reports/b4/ABLATION.md`](reports/b4/ABLATION.md), [`reports/b3-eda/SUMMARY.md`](reports/b3-eda/SUMMARY.md).

1. **The jump comes from combining features, not from one feature.**
   - Positive rate: train 0.046, val 0.044, test 0.046.
   - PR-AUC on val: best single feature 0.344, logistic regression 0.938, LightGBM 0.989.
   - No single behaviour separates the classes. A non-linear combination of spoof and wash traces does.
2. **No dominant feature.**
   - Top features by mean |SHAP| on val: 30-min pair dependence (0.72), cancels per order over 30 min (0.71), most orders in one minute (0.66), maker share of volume (0.55), share of orders behind the best price (0.51).
   - Median resting time ranks 14th (0.28); it is not dominant.
   - Ablation (the same LightGBM configuration refit on train, scored on val):

     | Features | Val PR-AUC |
     |---|---|
     | all 56 | 0.989 |
     | without the top 1 | 0.978 |
     | without the top 3 | 0.970 |
     | without the top 10 | 0.926 |

     The signal is spread across many features.
3. **Nothing leaks in.**
   - **Ids and time of day:** models trained on only the account id, or only the window's position in the day, score at chance on val (ROC-AUC 0.525 and 0.520, PR-AUC 0.048 against a positive rate of 0.044).
   - **Labels and simulator internals:** features are computed only from engine-events. A test checks that `features.py` imports nothing but the standard library and `marketcore`, and that the detector package never imports the simulator. Account id, `clientOrderId`, `orderId` and `sequence` are not features.
   - **Future events:** a window uses its own events, the trailing 30 minutes, and at most 5 s past its end (the price-impact horizon). Its row is emitted when the first event at or after end + 5 s arrives, *before* that event is applied. A test replaces everything from that point on and gets identical rows. The live detector raises the alert at that same moment, so the features are causal.
   - **Splits:** train, val and test are separate simulated days with separate symbols and books. Nothing crosses days.
4. **At the chosen threshold on test** (val-chosen, run 1): precision **0.959**, recall 0.916, **173 alerts/day** against 181 positive windows/day.

The real reason the scores are high is the data: the simulated manipulation is regular. Spoof orders are 3-6× their level and are cancelled right after the genuine leg fills; wash legs are placed inside the spread and taken by a ring partner. The scores measure how well the detector finds the B1 behaviours *as simulated*. The informative numbers are the unseen-variant recalls above, above all hidden wash rings at 0.59.

#### Known limitations

- **The detector's state is in memory.** After a restart it starts over from the end of the stream (or with `--from-beginning`, from the start), so windows that were open at the restart are scored on partial data.
- **No consumer group (by design).** The detector and the panel assign Kafka partitions directly. With a consumer group, the broker's group coordinator kept timing out on the detector's join and used ~90 % CPU. That slowed the engine's offset commits: a demo day took 18 min instead of 31 s. One detector process therefore handles all partitions; scaling out would mean assigning partition subsets explicitly.
- **Errors cluster at the start of each day.** On val (frozen model, 5 days), the first two 5-minute windows of the day are 9 % of all windows but hold 27 % of the false alarms (10 of 37) and 21 % of the missed windows (10 of 48). Per 1,000 negative windows that is 5.9 false alarms against 1.6 for the rest of the day, and the miss rate is 11 % against 5 %. The false-alarm excess lasts about 20 minutes: the first four windows hold 22 of the 37. The likely cause is a cold start, because the trailing 30-minute features have no history yet when the day opens; no ablation has confirmed that. The counts are small (one day of the five had no early errors at all).
- **Simulated ground truth.** All results are on simulated data, and the simulator was built from the same B1 notes as the features. They show that the pipeline works and how it generalises to unseen variants, not how it would perform on a real exchange.

---

## Design decisions

The full decision log, with the discussion behind each decision, is in [`docs/PLAN.md`](docs/PLAN.md) (in Turkish). The most important ones:

### Matching engine (part A)

| Decision | Why |
|---|---|
| **Price and quantity are `long`** (ticks and smallest units), never `double` | Binary floating point cannot represent most decimal prices exactly (0.1 + 0.2 ≠ 0.3). In an exchange, rounding errors become money. |
| **Priority at the same price comes from an engine-assigned `sequence`**, not a timestamp | Timestamps can collide or come from skewed clocks. A counter assigned in arrival order is unambiguous and deterministic. A test proves that a late-arriving order with an earlier timestamp still queues behind. |
| **The trade price is always the resting (maker) order's price** | The maker posted that price publicly; the taker accepted it. A buyer willing to pay 105 who hits a 100 offer pays 100. |
| **The engine is deterministic**: no system clock, no randomness, no iteration over hash-ordered collections | The same command sequence must always produce the same book and the same events. Replay-based recovery (below) depends on this. |
| **Time comes in with each command** (epoch ms); every event carries the time of the command that caused it | Reading the clock inside the engine would make a replay produce different timestamps. |
| **Single-threaded, one engine per symbol**, no locks | Matching is inherently sequential per instrument. One thread removes all lock contention and keeps results deterministic. Scaling happens across symbols, through Kafka partitions. |
| **Self-trade prevention**: if an incoming order would match the same account's resting order, matching stops; earlier fills stand, and the rest of the incoming order is cancelled (`SELF_TRADE_PREVENTION`) | Mirrors real venues. It also means wash trading here *requires* at least two colluding accounts, which makes the surveillance problem a more realistic, graph-shaped one. |
| **Idempotency through `clientOrderId`**, per account, for all time: a second order with the same (account, `clientOrderId`) is rejected as `DUPLICATE_CLIENT_ORDER_ID`, even if the first one has already filled | A client resending after a network error must not create a second order. Only *accepted* orders use up an id, so a client can fix an invalid order and resend it under the same id. This guarantees **at most one `OrderAccepted` per (account, `clientOrderId`)**, which the surveillance side relies on to join simulator labels to engine events. |

### Performance (part D)

| Decision | Why |
|---|---|
| **`ArrayOrderBook` is the default** (`ORDER_BOOK=array`); `TreeMapOrderBook` stays as the reference that the contract tests, the differential test and the crash-recovery test check it against | Same events, byte for byte, so the choice cannot change the output or a replay. In the engine it handles ×1.41–1.51 the commands per second (11.1 M → 15.7 M on the replayed days) and allocates about half as much per command ([`reports/d/BENCHMARK.md`](reports/d/BENCHMARK.md)). |
| **One array slot per price tick, per side, plus a bitset of non-empty levels**; each level is a doubly linked list of (recycled) nodes, found through a primitive `long → node` map | Best price is an index read, an order's price is directly its slot, cancelling from the middle of a level is O(1), and no `Long` is boxed. The list nodes are separate objects rather than links inside `Order`, so the model class carries no book-specific fields. |
| **Prices outside the window are never rejected** | An empty window re-centres, otherwise it grows (up to 2^20 levels). A level beyond that span goes to a small sorted overflow map, and the best price compares both, so the order of levels is always the reference book's. |

**Where the time goes.** The matching engine spends **0.06–0.10 µs per command** with the array book (JMH medians, no I/O: 64 ns on the replayed days, 104 ns on a deep synthetic book). Through Kafka, the engine's start-up replay of its 1.5M-command journal runs at about 560–580k commands/s, about **1.7–1.8 µs per command**, and the array book is only about 4 % faster there. So reading from Kafka and decoding JSON take about 95 % of each command's time. The next optimisation would be the message format and batching (a binary encoding, larger fetch and produce batches), not the order book. That is future work and not implemented.

### Kafka integration (part K)

| Decision | Why |
|---|---|
| **The `orders` topic *is* the journal** (event sourcing); retention is unlimited | No separate write-ahead log to build. The ordered command log is the source of truth, and the book can always be rebuilt from it. |
| **Recovery means replaying from the beginning, with no snapshot** | The engine is deterministic, so replaying all commands reproduces the book exactly. Commands before the last committed offset are applied **without republishing** their events. At this project's volume, a full replay takes seconds; a snapshot would only speed it up. |
| **Commit order: process commands → `flush` events → commit offset**. Offsets are never committed during replay. | Committing before the events are durable would lose events in a crash. Committing during replay would move the committed offset backwards, so a crash mid-replay would republish old events. |
| **Delivery guarantee**: book state reflects each command exactly once; events are published at least once | A crash between `flush` and commit republishes that batch's events. Because the engine is deterministic, the duplicates are **byte-for-byte identical** and consumers can drop them (for example by `tradeId`). The crash test checks that exactly that batch repeats, no more and no less. |
| **JSON messages**: every message has `"v": 1`, a `"type"` field and a `"symbol"`; the Kafka key is the symbol | Readable in Kafka UI and easy to consume from Python. The version field leaves room to change the format later. Keying by symbol keeps each symbol's messages ordered within one partition. |
| **Price and quantity must be JSON integers**: `100.0`, `1.5` and `"100"` are rejected | Jackson silently truncates `1.5` to `1` by default, which would quietly defeat the decision to use `long`. |
| **Unreadable messages are logged and skipped, and their offsets committed. Invalid *orders* are not "unreadable"**: they reach the engine and produce `OrderRejected`. Engine bugs stop the loop. | One malformed message must not halt the market or block it forever after a restart. But a quantity-0 order is a business event the client needs to hear about. And an unexpected engine exception means the book can no longer be trusted, so it is safer to stop than to keep trading. |
| **Partitions are assigned directly, not through group subscription** | There is exactly one engine per symbol, so rebalancing would add nothing but risk. Offsets are still committed through the consumer group. |

---

## Testing strategy

`mvn verify` runs **217 unit tests and 5 integration tests** (about a minute).

| Layer | What it covers |
|---|---|
| **Contract tests** (`OrderBookContractTest`, `MatchingEngineContractTest`) | Abstract test classes: every `OrderBook` implementation must pass the same suite. They check behaviour and **exact event sequences**: price-time priority, partial fills, market orders, cancels, validation, self-trade prevention, `clientOrderId` duplicates. |
| **Randomized invariant tests** (`RandomizedEngineContractTest`) | 5 seeds × 5,000 random commands, including invalid orders and duplicate resends. After **every** step: the book never crosses, each trade is at the maker's price and within the taker's limit, no self-trades, at most one acceptance per (account, `clientOrderId`), and quantity is conserved (`original = filled + cancelled + resting`). |
| **Differential test** (`OrderBookDifferentialTest`) | 5 seeds × 30,000 commands, including near, far and extreme prices, through `TreeMapOrderBook` and `ArrayOrderBook` (default window, and a 4-slot window that keeps growing and re-centring). Every event and the book contents must be identical. The contract and randomized suites also run against both array configurations. |
| **Codec tests** (`JsonCodecTest`) | Exact JSON output, and rejection of every malformed input: non-integer prices, a missing or invalid `clientOrderId`, an unknown version or type. |
| **Consumer tests with mocks** (`KafkaCommandConsumerTest`) | Commit only after flush, no commit when a send fails, poison messages skipped, replay without republishing, offsets never moving backwards during replay, duplicates still rejected after a restart. |
| **Integration tests on real Kafka** (Testcontainers) | `KafkaPipelineIT`: end to end, from commands to events. `KafkaCrashRecoveryIT`: 600 random commands; the engine is killed at a random point, either after a commit or between flush and commit, then restarted. The recovered book must match a reference engine that never crashed, and the event stream must be identical, or repeat exactly the uncommitted batch. |

**Tests are checked against deliberately broken code.** The key safety properties were verified by breaking the code on purpose and confirming the tests fail. Examples: removing the replay-time event muting, resuming from the committed offset instead of replaying from the beginning, disabling duplicate detection, letting rejected orders use up a `clientOrderId`. In one case this showed a test was too weak (duplicates hid behind deduplication), and the test was made stricter.

---

## Roadmap

| Part | Scope | Status |
|---|---|---|
| **A**: matching engine | Order book, matching, validation, time and symbol on events, self-trade prevention, idempotency | ✅ done |
| **K**: Kafka integration | Local Kafka, JSON codec, publisher and consumer, replay-based crash recovery | ✅ done |
| **B**: market surveillance | **B1** manipulation types and their data traces ✅ · **B2** labelled market simulator ✅ · **B3** feature engineering and EDA ✅ · **B4** LightGBM vs. Isolation Forest, error analysis on market makers ✅ · **B5** real-time scoring, SHAP explanations, Streamlit panel ✅ | ✅ done |
| **D**: performance | `ArrayOrderBook` behind the same contract tests plus a differential test ✅ · JMH benchmark ([`reports/d/BENCHMARK.md`](reports/d/BENCHMARK.md)): ×1.41–1.51 commands/s in the engine, about +4 % through Kafka ✅ · `ORDER_BOOK=array` is the default, `treemap` stays the reference in the tests ✅ · snapshots | in progress |

For part B in detail, see the domain notes in [`docs/B1-MANIPULATION.md`](docs/B1-MANIPULATION.md), the simulation design in [`docs/SIMULATION.md`](docs/SIMULATION.md) and the detection plan in [`docs/B3-PLAN.md`](docs/B3-PLAN.md). The planning doc [`docs/PLAN.md`](docs/PLAN.md) (part B section) is in Turkish.

---

## License

[MIT](LICENSE)
