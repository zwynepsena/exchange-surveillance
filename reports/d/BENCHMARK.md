# Part D: order book benchmark

**Result.**
- **Engine speed:** `ArrayOrderBook` processes **1.41× (replayed days) to 1.51× (deep synthetic book)** as many commands per second as `TreeMapOrderBook`, through `MatchingEngine` without Kafka or JSON.
- **Latency and allocation:** it halves median latency and allocates about half as much per command.
- **Same output:** it produces exactly the same events.
- **Through Kafka:** the gain shrinks to about 4 % (the engine's start-up replay of the 1.5M-command journal). The difference is barely larger than the run-to-run spread, because Kafka reads and JSON decoding take about 95 % of each command's time.

`ORDER_BOOK=array` is the engine's default since 14 Dec 2026; TreeMap stays as the reference in the tests.

## Setup

| | |
|---|---|
| Machine | Apple M3 MacBook (4 performance + 4 efficiency cores), 16 GB, macOS 26.7.3 |
| Power | **On AC power, Low Power Mode off** (the script checks both and refuses to start otherwise). Other apps closed; Kafka containers running for the journal-replay part. |
| JVM | Oracle Java HotSpot 64-Bit Server VM 21.0.8+12-LTS-250, `-Xms2g -Xmx2g`, default GC (G1) |
| Harness | JMH 1.37, one thread; per run 2 forks × (5 × 2 s warmup + 5 × 2 s measurement) |
| Run | 14 Dec 2026, 13:44–14:03, [`scripts/run_bench_d.sh`](../../scripts/run_bench_d.sh); raw results in [`plugged/`](plugged/) |

**What one operation is.** One command (NewOrder or Cancel) through `MatchingEngine` with the book under test. This includes the engine's own work: validation, the duplicate `clientOrderId` set, and the event objects. Kafka, JSON and I/O are not included. Events go to a listener that only counts them.

**Workloads.**
- **replay**: the exact command streams of simulated days 1–5 (239,258 commands; 77 % new orders, 23 % cancels, about 10 % of new orders MARKET). They are rebuilt from `data/raw` events by `scripts/export_bench_commands.py`. Before measuring, the benchmark replays every day once and checks that it reproduces that day's event and trade counts from `data/raw` (with both books). These books are **small**: at most 104 resting orders, about 10 levels per side.
- **synthetic**: seeded generator (seed 42, 1,000,000 commands) around a random-walk mid price. 62 % LIMIT, about 12 % of them marketable; 8 % MARKET; 30 % cancels of one of the last 2,000 orders. 0.5 % of orders are 2,000–5,000 ticks from the mid. The book gets **deep**: about 40,000 resting orders and 1,300–1,500 levels per side. The array book's windows grow from 1,024 to 9,000–14,000 slots, with no levels outside the window.

Each day starts on a fresh engine; at the end, the stream wraps around to day 1.

**Protocol.** 3 rounds with the books alternating (treemap, array, treemap, array, …). That gives 30 measurement iterations per book and workload, and both books see the same machine conditions. Throughput is the median and interquartile range of those 30 iterations. The protocol then runs the GC profiler once for each book, and times the engine's journal replay through Kafka 6 times, books alternating.

**Latency caveat.** `System.nanoTime` on Apple silicon ticks every 41.7 ns, so single-command samples come in steps of about 42 ns (42, 83, 125, 167, … ns). With the array book, the median command is now a single timer step, so p50 and p90 are coarse. Timing each sample also adds about two timer reads per operation. Compare books with throughput first; percentiles show the shape of the tail.

How to run:

```bash
cd sim && uv run python ../scripts/export_bench_commands.py      # once: data/bench/replay.txt
cd .. && scripts/run_bench_d.sh [out-dir]                         # the whole protocol, ~20 min
# a single JMH run:  mvn -q -Pjmh compile exec:exec@jmh -Dbench.args="EngineBenchmark -p book=array"
```

## 1. Throughput (commands/s, 30 iterations each)

| workload | TreeMap median (IQR) | Array median (IQR) | Array / TreeMap | time per command |
|---|---|---|---|---|
| replay | 11.11 M (11.00–11.20 M) | **15.69 M** (15.59–15.94 M) | **×1.41** | 90 → 64 ns |
| synthetic | 6.36 M (6.29–6.49 M) | **9.57 M** (9.34–9.81 M) | **×1.51** | 157 → 104 ns |

Every one of the 30 array iterations is faster than every one of the 30 TreeMap iterations, in both workloads. The three rounds agree within about 1 % (round medians: TreeMap replay 11.06–11.18 M, array 15.65–15.84 M).

## 2. Latency per command (range over the 3 rounds)

| workload | book | p50 | p90 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|
| replay | TreeMap | 83 ns | 125 ns | 250 ns | 3.8–9.0 µs | 296–307 µs |
| replay | Array | **42 ns** | 125 ns | **167 ns** | **2.2–3.7 µs** | 278–287 µs |
| synthetic | TreeMap | 125 ns | 250 ns | 458 ns | 0.88–1.0 µs | 7–151 µs |
| synthetic | Array | **42 ns** | **167 ns** | **375 ns** | 0.79–0.88 µs | 9–13 µs |

- **Median to p99:** the array book is one or two timer steps faster at p50 and p99. At p90 it is faster on synthetic and equal on replay.
- **p99.9:** both books are in the same range on synthetic. On replay the array book is lower, but both vary by 2× between rounds.
- **p99.99:** about 0.3 ms on replay for both books. This is not book work: it is GC, safepoints and the OS. It is also not the engine restart at the end of each day, which happens only once every ~48,000 commands.

## 3. Allocation (JMH `-prof gc`, one fork)

| workload | TreeMap | Array | GC time over 10 s (TreeMap / Array) |
|---|---|---|---|
| replay | 196 B / command | **104 B / command** | 27 / 22 ms |
| synthetic | 168 B / command | **103 B / command** | 819 / 1,143 ms |

The remaining ~100 B per command belong to the engine, not the book: the command object, the event records, and the `(account, clientOrderId)` key plus its HashSet entry.

On synthetic, the array book spends *more* time in GC over the same 10 s. It allocates less per command but processes 50 % more commands, and each young collection copies the same ~40,000 live resting orders. So GC time grows with the number of collections, not with bytes per command.

## 4. Through Kafka: the engine's journal replay

At start-up the engine replays its whole Kafka journal: 1,544,048 commands are read from Kafka, JSON-decoded and matched. Their events are not published again. The protocol timed this 6 times, alternating books:

| book | runs | commands/s | time per command |
|---|---|---|---|
| TreeMap | 562 k, 571 k, 539 k | 557 k on average | 1.80 µs |
| Array | 556 k, 588 k, 596 k | 580 k on average | 1.72 µs |

The array book is about 4 % faster here. The two ranges almost meet (TreeMap's best run, 571 k, against the array book's slowest, 556 k), so this is a small effect, not a ×1.4. The book is 0.06–0.10 µs of each command's 1.7–1.8 µs; the rest is Kafka and JSON.

## 5. Where the speedup comes from

The matching loop asks the book three things on every iteration: `isEmpty(opposite)`, `bestPrice(opposite)` and `peekBest(opposite)`. Cancels look an order up by id and take it out of the middle of its level. The two books do these very differently:

| operation | TreeMapOrderBook | ArrayOrderBook |
|---|---|---|
| best price / best order | `firstKey()` / `firstEntry()`: walk down the left spine of a red-black tree, with a comparator call per node (a reversed comparator for bids) | read one index (`best`) and one array slot |
| price → level on add | tree search over boxed `Long` keys; a new level allocates a `TreeMap.Entry` and an `ArrayDeque` | `price − base` is the array index; emptied levels stay in place and are reused |
| find order by id | `HashMap<Long, Order>`: boxes the id, chases a node | open-addressing `long[]` / `Node[]` table: no boxing, usually one probe |
| cancel from the middle of a level | `ArrayDeque.remove(order)`: a **linear scan** of the level | unlink from a doubly linked list of nodes: O(1) |
| next level after the best one empties | tree successor | bitset scan, 64 slots per step (`Long.numberOfTrailingZeros`) |
| allocation per resting order | `HashMap.Node` + boxed `Long` (+ per-level entry and deque) | none once warmed up (list nodes are recycled) |

The level lists are made of separate node objects, not links stored inside `Order`. The model class carries no book-specific fields, at the cost of one pointer hop per order.

**Why the gain is ×1.4–1.5 and not ×5.** The book is only part of each command's cost. The engine allocates a command, 2–4 event records and a duplicate-id key for every command whatever the book, and that work is identical in both runs. On **replay** the TreeMap is also already cheap: at most about 10 levels per side means a tree depth of 3–4, and levels are short, so `ArrayDeque.remove` scans little. The gain there comes mostly from fewer pointer chases, no boxing, and roughly half the allocation. On **synthetic** the book is deep (about 1,400 levels per side, tree depth about 11), so every best-price lookup and every add costs TreeMap more, and the gap widens.

**What it costs.**
- **Memory.** Each side keeps a `Level[]` window (1,024 slots to start: about 4 KB of references plus a 128-byte bitset). It grows when prices spread out: 9,000–14,000 slots on synthetic, at most 2^20 slots (about 4 MB) per side per symbol.
- **Rare growth copies.** Growing copies the non-empty levels into the new window. A diagnosis run with a pre-sized window (`-p book=array-presized`) showed no tail difference, so growth does not show up in the percentiles.
- **Code.** The class is about 300 lines more than TreeMap's, mostly the growth, re-centring and overflow paths for prices outside the window. Those paths are covered by contract tests run with a 4-slot window and by the differential test.

## 6. Correctness and the decision

- **Same events.** `OrderBookDifferentialTest` covers 5 seeds × 30,000 commands, including near, far and extreme prices. Both books also reproduce the replayed days' event and trade counts.
- **Real Kafka.** With the array book, `EngineApp` replayed the whole journal and passed the Python Kafka tests, which compare live engine output with the reference engine. The crash-recovery integration test checks the array default against a TreeMap reference.
- **Decision (14 Dec 2026).** `ORDER_BOOK=array` is the default. TreeMap stays as the reference in the contract, differential and crash-recovery tests.
- **What would make the system faster now:** the message format and batching (a binary encoding, larger fetch and produce batches), not the book. That is future work.

## Appendix: earlier run on battery with Low Power Mode

The first measurements (raw results in [`battery-lpm/`](battery-lpm/)) ran on battery with macOS Low Power Mode on. I only noticed after the runs. Background apps were also active, so one TreeMap fork collapsed to 0.5–1.8 M/s and a single comparison run was too noisy. Those runs used the same interleaved protocol. Compared with the plugged-in run:

| | battery + Low Power Mode | plugged in |
|---|---|---|
| replay, TreeMap → Array | 6.37 M → 9.23 M (×1.45) | 11.11 M → 15.69 M (×1.41) |
| synthetic, TreeMap → Array | 3.76 M → 5.65 M (×1.50) | 6.36 M → 9.57 M (×1.51) |
| journal replay through Kafka | 186–307 k/s, no consistent difference | 539–596 k/s, array about 4 % faster |
| spread (IQR around the median) | up to −14 % / +6 % | ±1–3 % |

The ratios held; the absolute numbers rose by 1.7–1.8×. The battery run also suggested a worse array p99.9 on synthetic, but the pre-sized-window diagnosis showed TreeMap's tail just as high, and the plugged-in run puts both at 0.8–1.0 µs.
