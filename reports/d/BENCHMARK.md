# Part D: order book benchmark

**Result.** `ArrayOrderBook` processes **1.45× (replay) to 1.50× (synthetic)** as many commands per second as `TreeMapOrderBook`. It roughly halves median latency, allocates about half as much per command, and produces exactly the same events. The gain is measured through `MatchingEngine` without Kafka or JSON. Through the real Kafka path, replaying the 1.5M-command journal, the two books cannot be told apart: Kafka and JSON cost 3–5 µs per command (see "What this means for the engine").

## Setup

| | |
|---|---|
| Machine | Apple M3 MacBook (4 performance + 4 efficiency cores), 16 GB, macOS 26.7.3 |
| Power | **On battery, with macOS Low Power Mode on** (this Mac enables it on battery). All runs below had the same conditions. Absolute numbers are lower than plugged in; the book-to-book ratios are the result. |
| JVM | Oracle Java HotSpot 64-Bit Server VM 21.0.8+12-LTS-250, `-Xms2g -Xmx2g`, default GC (G1) |
| Harness | JMH 1.37, one thread; per run 2 forks × (5 × 2 s warmup + 5 × 2 s measurement) |
| Background | Kafka containers idle (about 3 % of a core). VS Code and the window server used more than one core at times: this is a working laptop, not a quiet benchmark host. |

**What one operation is.** One command (NewOrder or Cancel) through `MatchingEngine` with the book under test. This includes the engine's own work: validation, the duplicate `clientOrderId` set, and the event objects. Kafka, JSON and I/O are not included. Events go to a listener that only counts them.

**Workloads.**
- **replay**: the exact command streams of simulated days 1–5 (239,258 commands; 77 % new orders, 23 % cancels, about 10 % of new orders MARKET). They are rebuilt from `data/raw` events by `scripts/export_bench_commands.py`. Before measuring, the benchmark replays every day once and checks that it reproduces that day's event and trade counts from `data/raw` (with both books). These books are **small**: at most 104 resting orders, about 10 levels per side.
- **synthetic**: seeded generator (seed 42, 1,000,000 commands) around a random-walk mid price. 62 % LIMIT, about 12 % of them marketable; 8 % MARKET; 30 % cancels of one of the last 2,000 orders. 0.5 % of orders are 2,000–5,000 ticks from the mid. The book gets **deep**: about 40,000 resting orders and 1,300–1,500 levels per side. The array book's windows grow from 1,024 to 9,000–14,000 slots, with no levels outside the window.

Each day starts on a fresh engine; at the end, the stream wraps around to day 1.

**Method for the comparison.** A first single run of both books was too noisy: one TreeMap fork collapsed to 0.5–1.8 M/s during background activity. The comparison below is therefore **3 rounds, run alternately** (treemap, array, treemap, array, …). That gives 30 measurement iterations per book and workload, and both books see the same interference. Throughput is reported as the median and interquartile range of those 30 iterations, which is robust to short bursts.

**Latency caveat.** `System.nanoTime` on Apple silicon ticks every 41.7 ns, so single-command samples come in steps of about 42 ns (83, 125, 208, 250, … ns). p50 and p90 are therefore coarse. Timing each sample also adds about two timer reads per operation. Compare books with throughput first; percentiles show the shape of the tail.

How to run:

```bash
cd sim && uv run python ../scripts/export_bench_commands.py      # once: data/bench/replay.txt
cd .. && mvn -q -Pjmh compile exec:exec@jmh -Dbench.args="EngineBenchmark -rf json -rff reports/d/<name>.json"
#   one book only: add  -p book=array   (or treemap)
```

## 1. Baseline: TreeMapOrderBook (first run)

Raw results: [`baseline-treemap.json`](baseline-treemap.json).

| workload | throughput (commands/s) | p50 | p90 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|
| replay | 5.99 M ± 0.91 M | 125 ns | 250 ns | 500 ns | 12.3 µs | 524 µs |
| synthetic | 3.18 M ± 0.69 M | 209 ns | 500 ns | 1.21 µs | 18.4 µs | 402 µs |

(± is JMH's 99.9 % confidence interval.)

## 2. TreeMap vs Array

Raw results: [`rounds/`](rounds/) (one JSON per round and book), [`gc-profile.json`](gc-profile.json), [`presized-diagnosis.json`](presized-diagnosis.json).

### Throughput (commands/s, 30 iterations each)

| workload | TreeMap median (IQR) | Array median (IQR) | Array / TreeMap |
|---|---|---|---|
| replay | 6.37 M (6.04–6.54 M) | **9.23 M** (9.05–9.31 M) | **×1.45** |
| synthetic | 3.76 M (3.22–3.99 M) | **5.65 M** (5.19–5.89 M) | **×1.50** |

The interquartile ranges do not overlap. Each round on its own gives the same order (array faster in all 6 book–workload–round pairs).

### Latency per command (range over the 3 rounds)

| workload | book | p50 | p90 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|
| replay | TreeMap | 125–166 ns | 209–333 ns | 375 ns–1.0 µs | 6.5–57 µs | 0.49–0.73 ms |
| replay | Array | **83 ns** | **208 ns** | **292 ns** | **1.4–1.5 µs** | 0.44–0.47 ms |
| synthetic | TreeMap | 208–250 ns | 417–584 ns | 750 ns–1.7 µs | 1.5–56 µs | 0.01–0.92 ms |
| synthetic | Array | **84 ns** | **291 ns** | **625–666 ns** | 2.2–2.8 µs | 0.02–0.13 ms |

TreeMap's upper ends (57 µs and 56 µs at p99.9) come from round 1, which was also its slowest throughput round: background activity hit that round. Without it, TreeMap's p99.9 is 6.5 µs (replay) and 1.5 µs (synthetic).

**The synthetic p99.9 is not a book difference.** In the rounds, Array's synthetic p99.9 (2.2–2.8 µs) was above TreeMap's (1.5 µs).
- **Window growth is not the cause.** A diagnosis run with the window pre-sized to 16,384 slots (`-p book=array-presized`, so no growth at all) gave the same p99.9 of 2.5 µs.
- **TreeMap varies just as much.** In that same run TreeMap's p99.9 was 3.2 µs.
- **Both books' tails are mostly GC.** Both spend about 8–10 % of the synthetic run in GC: young collections copy the ~40,000 live resting orders.

The p99.99 values (about 0.5 ms on replay, for both books) are also not book work. They are GC pauses, safepoints and the OS.

### Allocation (JMH `-prof gc`, one fork)

| workload | TreeMap | Array |
|---|---|---|
| replay | 196 B / command | **104 B / command** |
| synthetic | 168 B / command | **103 B / command** |

The remaining ~100 B per command belong to the engine, not the book: the command object, the event records, and the `(account, clientOrderId)` key plus its HashSet entry.

## 3. Where the speedup comes from

The matching loop asks the book three things on every iteration: `isEmpty(opposite)`, `bestPrice(opposite)` and `peekBest(opposite)`. Cancels look an order up by id and take it out of the middle of its level. The two books do these very differently:

| operation | TreeMapOrderBook | ArrayOrderBook |
|---|---|---|
| best price / best order | `firstKey()` / `firstEntry()`: walk down the left spine of a red-black tree, with a comparator call per node (a reversed comparator for bids) | read one index (`best`) and one array slot |
| price → level on add | tree search over boxed `Long` keys; a new level allocates a `TreeMap.Entry` and an `ArrayDeque` | `price − base` is the array index; emptied levels stay in place and are reused |
| find order by id | `HashMap<Long, Order>`: boxes the id, chases a node | open-addressing `long[]` / `Node[]` table: no boxing, usually one probe |
| cancel from the middle of a level | `ArrayDeque.remove(order)`: a **linear scan** of the level | unlink from a doubly linked list: O(1) |
| next level after the best one empties | tree successor | bitset scan, 64 slots per step (`Long.numberOfTrailingZeros`) |
| allocation per resting order | `HashMap.Node` + boxed `Long` (+ per-level entry and deque) | none once warmed up (list nodes are recycled) |

**Why the gain is ×1.5 and not ×5.** The book is only part of each command's cost. The engine allocates a command, 2–4 event records and a duplicate-id key for every command whatever the book, and that work is identical in both runs. On **replay** the TreeMap is also already cheap: at most about 10 levels per side means a tree depth of 3–4, and levels are short, so `ArrayDeque.remove` scans little. The gain there comes mostly from fewer pointer chases, no boxing, and roughly half the allocation (196 → 104 B). On **synthetic** the book is deep (about 1,400 levels per side, tree depth about 11), so every best-price lookup and every add costs TreeMap more, and the gap widens slightly.

**What it costs.**
- **Memory.** Each side keeps a `Level[]` window (1,024 slots to start: about 4 KB of references plus a 128-byte bitset). It grows when prices spread out: 9,000–14,000 slots on synthetic, at most 2^20 slots (about 4 MB) per side per symbol.
- **Rare growth copies.** Growing copies the non-empty levels into the new window.
- **Code.** The class is about 300 lines more than TreeMap's, mostly the growth, re-centring and overflow paths for prices outside the window. Those paths are covered by contract tests run with a 4-slot window and by the differential test.

## 4. What this means for the engine

- **No behaviour change.** Both books produce identical event streams: `OrderBookDifferentialTest` covers 5 seeds × 30,000 commands, and both books reproduce the replayed days' event and trade counts. With `ORDER_BOOK=array`, `EngineApp` replayed the whole journal and passed the Python Kafka tests, which compare live engine output with the reference engine. Switching books cannot change the dataset.
- **The book is not the bottleneck in the Kafka path (measured).** I timed the engine's full journal replay at start-up: 1,537,821 commands read from Kafka, JSON-decoded and matched (events are not published during replay). Four runs, alternating books:

  | run | book | time | commands/s |
  |---|---|---|---|
  | 1 | treemap | 6.34 s | 242 k |
  | 2 | array | 8.25 s | 186 k |
  | 3 | treemap | 5.68 s | 271 k |
  | 4 | array | 5.01 s | 307 k |

  That is 3–5 µs per command, against 0.11–0.18 µs for the engine itself with the array book (0.16–0.27 µs with TreeMap), and the run-to-run spread is bigger than any book difference. Today, in `EngineApp`, a switch would not make the system measurably faster: Kafka reads and JSON decoding dominate.
- **Decision (14 Dec 2026):** `ORDER_BOOK=array` is the default. TreeMap stays as the reference in the contract, differential and crash-recovery tests.
- **Where it would matter.** At higher volumes (deeper books, more symbols per process) or with a faster transport, the array book's lower allocation and flatter tail would count for more.
- **Numbers are from battery with Low Power Mode.** A plugged-in rerun would raise both books' absolute numbers. The comparison was interleaved under identical conditions, so I expect the ratios to hold, but they have not been re-measured plugged in.
