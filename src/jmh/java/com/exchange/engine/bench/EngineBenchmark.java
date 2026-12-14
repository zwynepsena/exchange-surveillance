package com.exchange.engine.bench;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.ArrayOrderBook;
import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.TreeMapOrderBook;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.event.EventListener;
import org.openjdk.jmh.annotations.*;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * One operation = one command (NewOrder or Cancel) through MatchingEngine with the chosen book, from a realistic
 * stream. Engine work outside the book (validation, the duplicate-clientOrderId set, event objects) is included,
 * so the numbers are per command as the engine sees it, not per book call. No Kafka, no JSON.
 *
 * The stream runs day by day; at the end of a day a fresh engine starts the next day (wrapping around). That
 * restart happens inside one measured operation every ~45,000 (replay) or 1,000,000 (synthetic) commands, far
 * beyond p99.9.
 *
 * Latency (SampleTime) on macOS: System.nanoTime ticks every ~41.7 ns on Apple silicon, so single-command samples
 * are quantised to that step; percentiles below ~100 ns are coarse.
 */
@State(Scope.Thread)
@Fork(value = 2, jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
public class EngineBenchmark {

    @Param({"replay", "synthetic"})
    public String workload;

    @Param({"treemap", "array"})
    public String book;

    private Workload w;
    private Supplier<OrderBook> books;
    private int day, idx;
    private EngineCommand[] cmds;
    private MatchingEngine engine;
    private long events;

    private final EventListener sink = this::count;

    private void count(EngineEvent e) {
        events++;
    }

    static Supplier<OrderBook> books(String name) {
        return switch (name) {
            case "treemap" -> TreeMapOrderBook::new;
            case "array" -> ArrayOrderBook::new;
            case "array-presized" -> () -> new ArrayOrderBook(1 << 14, ArrayOrderBook.DEFAULT_MAX_LEVELS);  // diagnosis only
            default -> throw new IllegalArgumentException("Unknown book: " + name);
        };
    }

    @Setup(Level.Trial)
    public void setUp() {
        w = Workload.load(workload);
        books = books(book);
        w.verify(books);
        day = 0;
        startDay();
    }

    private void startDay() {
        Workload.Day d = w.days.get(day);
        cmds = d.commands();
        idx = 0;
        engine = new MatchingEngine(d.symbol(), books.get(), sink);
    }

    private long step() {
        if (idx == cmds.length) {
            day = (day + 1) % w.days.size();
            startDay();
        }
        return Workload.run(engine, cmds[idx++]);
    }

    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.SECONDS)
    public long throughput() {
        return step();
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.NANOSECONDS)
    public long latency() {
        return step();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        if (events == 0) throw new IllegalStateException("no events: the benchmark did nothing");
    }
}
