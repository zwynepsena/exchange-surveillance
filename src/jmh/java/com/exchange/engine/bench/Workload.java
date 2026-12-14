package com.exchange.engine.bench;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.TradeExecuted;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

/**
 * A command stream for the benchmark: one or more "days", each a separate symbol replayed into a fresh engine.
 *
 *   replay    : the exact command stream of simulated days, rebuilt from data/raw by
 *               scripts/export_bench_commands.py (verified against the day's event and trade counts)
 *   synthetic : a seeded generator (no data needed), see {@link #synthetic}
 */
public final class Workload {

    public record Day(String symbol, EngineCommand[] commands, long expectedEvents, long expectedTrades) {
    }

    public final String name;
    public final List<Day> days;

    private Workload(String name, List<Day> days) {
        this.name = name;
        this.days = days;
    }

    public long commandCount() {
        return days.stream().mapToLong(d -> d.commands.length).sum();
    }

    public static Workload load(String name) {
        return switch (name) {
            case "replay" -> replay(Path.of(System.getProperty("bench.replay", "data/bench/replay.txt")));
            case "synthetic" -> synthetic(42, 1_000_000);
            default -> throw new IllegalArgumentException("Unknown workload: " + name);
        };
    }

    public static Workload replay(Path file) {
        if (!Files.exists(file)) {
            throw new IllegalStateException(file.toAbsolutePath() + " is missing. Create it with: "
                    + "cd sim && uv run python ../scripts/export_bench_commands.py");
        }
        List<Day> days = new ArrayList<>();
        try (BufferedReader in = Files.newBufferedReader(file)) {
            String symbol = null;
            long events = -1, trades = -1;
            List<EngineCommand> cmds = new ArrayList<>();
            for (String line; (line = in.readLine()) != null; ) {
                if (line.startsWith("#")) {
                    if (symbol != null) days.add(new Day(symbol, cmds.toArray(EngineCommand[]::new), events, trades));
                    cmds = new ArrayList<>();
                    for (String kv : line.substring(1).trim().split(" ")) {
                        String[] p = kv.split("=");
                        switch (p[0]) {
                            case "symbol" -> symbol = p[1];
                            case "events" -> events = Long.parseLong(p[1]);
                            case "trades" -> trades = Long.parseLong(p[1]);
                            default -> { }
                        }
                    }
                    continue;
                }
                String[] f = line.split(",");
                if (f[0].equals("N")) {
                    cmds.add(new NewOrderCommand(Long.parseLong(f[1]), Long.parseLong(f[2]), f[3], Side.valueOf(f[4]),
                            OrderType.valueOf(f[5]), Long.parseLong(f[6]), Long.parseLong(f[7])));
                } else {
                    cmds.add(new CancelCommand(Long.parseLong(f[1]), Long.parseLong(f[2])));
                }
            }
            if (symbol != null) days.add(new Day(symbol, cmds.toArray(EngineCommand[]::new), events, trades));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return new Workload("replay", days);
    }

    /**
     * Seeded synthetic order flow around a random-walk mid price of ~10,000 ticks:
     *   62% LIMIT (distance from mid roughly exponential, ~12% marketable), 8% MARKET, 30% cancels of one of the
     *   last 2,000 orders (some already filled → CancelRejected), and 0.5% LIMIT orders 2,000-5,000 ticks away from
     *   mid (stale or fat-finger orders that widen the book's price range). 200 accounts, quantities 1-100.
     */
    public static Workload synthetic(long seed, int n) {
        Random rnd = new Random(seed);
        EngineCommand[] cmds = new EngineCommand[n];
        long mid = 10_000, ts = 1_700_000_000_000L;
        long newOrders = 0;
        for (int i = 0; i < n; i++) {
            ts += 1 + rnd.nextInt(20);
            if (rnd.nextInt(50) == 0) mid = Math.max(500, mid + rnd.nextInt(5) - 2);
            int dice = rnd.nextInt(1000);
            if (dice < 300 && newOrders > 0) {
                long back = 1 + rnd.nextInt((int) Math.min(newOrders, 2_000));
                cmds[i] = new CancelCommand(ts, newOrders - back + 1);       // orderIds are 1, 2, 3, ... per engine
                continue;
            }
            long acc = rnd.nextInt(200);
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            long qty = 1 + rnd.nextInt(100);
            String cid = "s" + i;
            if (dice < 380) {
                cmds[i] = NewOrderCommand.market(ts, acc, cid, side, qty);
            } else {
                long dist;
                if (dice < 385) dist = 2_000 + rnd.nextInt(3_001);
                else dist = (long) Math.floor(-Math.log(1 - rnd.nextDouble()) * 6) - 1;   // -1 = one tick through
                long price = Math.max(1, side == Side.BUY ? mid - dist : mid + dist);
                cmds[i] = NewOrderCommand.limit(ts, acc, cid, side, price, qty);
            }
            newOrders++;
        }
        return new Workload("synthetic", List.of(new Day("SYN-" + seed, cmds, -1, -1)));
    }

    /** Replays every day once and checks the event and trade counts (replay only). Returns total events. */
    public long verify(Supplier<OrderBook> books) {
        long total = 0;
        for (Day d : days) {
            long[] ev = {0, 0};
            MatchingEngine engine = new MatchingEngine(d.symbol, books.get(), e -> {
                ev[0]++;
                if (e instanceof TradeExecuted) ev[1]++;
            });
            for (EngineCommand c : d.commands) run(engine, c);
            if (d.expectedEvents >= 0 && (ev[0] != d.expectedEvents || ev[1] != d.expectedTrades)) {
                throw new IllegalStateException(d.symbol + ": replay gave " + ev[0] + " events / " + ev[1]
                        + " trades, data/raw has " + d.expectedEvents + " / " + d.expectedTrades);
            }
            total += ev[0];
        }
        return total;
    }

    public static long run(MatchingEngine engine, EngineCommand c) {
        if (c instanceof NewOrderCommand o) return engine.submit(o);
        engine.cancel((CancelCommand) c);
        return 0;
    }
}
