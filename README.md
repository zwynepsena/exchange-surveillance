# Matching Engine + Kafka + Market Surveillance

A price-time priority **order matching engine** in Java, connected to **Kafka** as an event-sourced system. Next comes a **market-surveillance** module in Python that detects manipulation (wash trading, spoofing, layering) in the engine's output.

The project shows two things side by side:

1. **Engineering:** a deterministic, well-tested matching engine. Kafka is its command journal, and the engine survives crashes by replaying that journal.
2. **Data science** (in progress): a simulator produces labelled market activity, and a detection model learns to separate manipulators from legitimate traders who look like them, such as market makers.

**Status:** the engine (part A) and the Kafka integration (part K) are complete. Surveillance (part B) is next; see the [Roadmap](#roadmap).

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
 │  MatchingEngine ──► OrderBook (TreeMap price levels,   │
 │        │                       FIFO queue per level)   │
 │        ▼                                               │
 │  KafkaEventPublisher   (implements EventListener)      │
 └────────────────────────┬───────────────────────────────┘
                          ▼
               ┌────────────────────────────┐
               │ Kafka topic: engine-events │  ← accepted / rejected / trade /
               └────────────┬───────────────┘    rested / cancelled
                            ▼
 ┌──────────────────── Python (part B) ────────────────────┐
 │  Surveillance: features → rules + ML → alerts → panel   │
 └─────────────────────────────────────────────────────────┘
```

The engine core (`engine`, `book`, `model`, `command`, `event` packages) has **no dependency on Kafka or JSON**. It emits events through the one-method `EventListener` interface: tests record them in a list, and in production `KafkaEventPublisher` writes them to Kafka. All Kafka code lives in `com.exchange.engine.kafka`.

### Project layout

```
src/main/java/com/exchange/engine/
├── MatchingEngine.java          matching, validation, self-trade prevention, duplicate detection
├── book/                        OrderBook interface + TreeMapOrderBook
├── model/                       Order, Side, OrderType
├── command/                     NewOrderCommand, CancelCommand (sealed EngineCommand)
├── event/                       OrderAccepted, TradeExecuted, ... (sealed EngineEvent)
└── kafka/                       JsonCodec, KafkaCommandConsumer, KafkaEventPublisher, EngineApp
docs/
├── PLAN.md                      full plan and decision log (Turkish, personal planning doc)
├── B1-MANIPULATION.md           manipulation types and their traces in our data
└── SIMULATION.md                design of the labelled market simulation (B2)
docker-compose.yml               local Kafka (KRaft) + topics + Kafka UI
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
mvn -q compile exec:exec             # env: KAFKA_BOOTSTRAP (localhost:9092), one process handles every symbol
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

**Feature engineering (B3) reads only these files, never Kafka.** For fast parameter tuning without Kafka, `--engine local` runs the same simulation on a Python copy of the engine and writes to `data/local/`; that data is not used for training.

#### Why Kafka is pinned to 4.0.2

The first full 30-day run (on Kafka 4.0.0) stopped during day 13. The broker's group coordinator hit [KAFKA-19888](https://issues.apache.org/jira/browse/KAFKA-19888): after the clock stepped backwards (common inside Docker's VM on a Mac), it tried to record a negative queue time in a metrics histogram and threw. From then on it answered every offset commit with an "unknown server error", and only a broker restart clears that state. The engine did what it is designed to do: it does not commit what it cannot confirm, so it stopped, and nothing was lost (a restart replays from the last commit). The half-generated day, however, had already used up its symbol in the journal. So we pinned the broker, in `docker-compose.yml` and in the Testcontainers ITs, to **4.0.2**, the smallest upgrade containing the fix (also in 4.1.2 and 4.2.0), and regenerated all 30 days from an empty journal. The engine's stop-on-commit-failure behaviour was deliberately left unchanged.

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

`mvn verify` runs **93 unit tests and 5 integration tests** (about 40 seconds).

| Layer | What it covers |
|---|---|
| **Contract tests** (`OrderBookContractTest`, `MatchingEngineContractTest`) | Abstract test classes: every `OrderBook` implementation must pass the same suite. They check behaviour and **exact event sequences**: price-time priority, partial fills, market orders, cancels, validation, self-trade prevention, `clientOrderId` duplicates. |
| **Randomized invariant tests** (`RandomizedEngineContractTest`) | 5 seeds × 5,000 random commands, including invalid orders and duplicate resends. After **every** step: the book never crosses, each trade is at the maker's price and within the taker's limit, no self-trades, at most one acceptance per (account, `clientOrderId`), and quantity is conserved (`original = filled + cancelled + resting`). |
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
| **B**: market surveillance | **B1** manipulation types and their data traces ✅ · **B2** labelled market simulator ✅ · **B3** feature engineering and EDA · **B4** LightGBM vs. Isolation Forest, graph features, error analysis on market makers · **B5** real-time scoring, SHAP explanations, Streamlit dashboard | in progress |
| **D**: performance (optional) | Array-based order book behind the same contract tests, JMH benchmarks, snapshots | later |

For part B in detail, see the domain notes in [`docs/B1-MANIPULATION.md`](docs/B1-MANIPULATION.md) and the simulation design in [`docs/SIMULATION.md`](docs/SIMULATION.md). The planning doc [`docs/PLAN.md`](docs/PLAN.md) (part B section) is in Turkish.
