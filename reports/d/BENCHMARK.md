# Part D: order book benchmark

## Setup

| | |
|---|---|
| Machine | Apple M3 (4 performance + 4 efficiency cores), 16 GB, macOS 26.7.3, on mains power, `caffeinate -i` |
| JVM | Oracle Java HotSpot 64-Bit Server VM 21.0.8+12-LTS-250, `-Xms2g -Xmx2g`, default GC (G1) |
| Harness | JMH 1.37, 2 forks × (5 × 2 s warmup + 5 × 2 s measurement), one thread |
| Background | Kafka and Kafka UI containers idle (about 3 % of one core); no engine, no simulator running |

**What one operation is.** One command (NewOrder or Cancel) through `MatchingEngine` with the book under test. This includes the engine's own work: validation, the duplicate `clientOrderId` set, and creating event objects. Kafka, JSON and I/O are not included. Events go to a listener that only counts them. The numbers are therefore per command as the engine sees it, not per book call. The book's share of the time is diluted by the rest of the engine.

**Workloads.**
- **replay**: the exact command streams of simulated days 1–5 (239,258 commands; 77 % new orders, 23 % cancels, about 10 % of new orders MARKET). They are rebuilt from `data/raw` events by `scripts/export_bench_commands.py`. Before measuring, the benchmark replays every day once and checks that it reproduces that day's event and trade counts from `data/raw`.
- **synthetic**: a seeded generator (seed 42, 1,000,000 commands) around a random-walk mid price. 62 % LIMIT, about 12 % of them marketable; 8 % MARKET; 30 % cancels of one of the last 2,000 orders. 0.5 % of orders are 2,000–5,000 ticks from the mid, so the book has a wide price range. Its books are deeper than the replay days', so it is slower per command.

Each day starts on a fresh engine; at the end, the stream wraps around to day 1.

**Latency caveat.** `System.nanoTime` on Apple silicon ticks every 41.7 ns, so single-command samples come in steps of about 42 ns (125, 250, 333, … ns). p50 and p90 are therefore coarse. Timing each sample also adds roughly two timer reads to every operation, which is why the sampled mean (321 ns) is higher than 1 / throughput (167 ns). Compare books with throughput first. Percentiles show the shape of the tail.

How to run:

```bash
cd sim && uv run python ../scripts/export_bench_commands.py      # once: data/bench/replay.txt
cd .. && mvn -q -Pjmh compile exec:exec@jmh -Dbench.args="EngineBenchmark -rf json -rff reports/d/<name>.json"
```

## 1. Baseline: TreeMapOrderBook

Raw results: [`baseline-treemap.json`](baseline-treemap.json).

| workload | throughput (commands/s) | p50 | p90 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|---|
| replay | 5.99 M ± 0.91 M | 125 ns | 250 ns | 500 ns | 12.3 µs | 524 µs |
| synthetic | 3.18 M ± 0.69 M | 209 ns | 500 ns | 1.21 µs | 18.4 µs | 402 µs |

(± is JMH's 99.9 % confidence interval over 10 measurement iterations. The spread is typical for a laptop.)

The jump between p99 and p99.9 (0.5 µs → 12 µs) is not matching work: no single command in these streams sweeps enough levels to take 12 µs. The likely causes are GC pauses (every command allocates its command and event objects), safepoints and OS interrupts. Section 3 checks this with the GC profiler on both books.
