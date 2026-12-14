package com.exchange.engine;

import com.exchange.engine.book.ArrayOrderBook;
import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.TreeMapOrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The same seeded random command stream through the reference TreeMapOrderBook and through ArrayOrderBook (default
 * window, and a tiny window that keeps growing, re-centring and using far levels): every event must be identical,
 * in the same order, and the books must hold the same levels and orders at checkpoints and at the end.
 *
 * Prices: mostly near a drifting mid, some far away (beyond the tiny window's maximum span), a few extreme ones
 * (1 tick, close to Long.MAX_VALUE), plus market orders, cancels (some of orders already gone), duplicate
 * clientOrderIds and invalid orders.
 */
class OrderBookDifferentialTest {

    private static final int COMMANDS = 30_000;

    static List<EngineCommand> stream(long seed) {
        Random rnd = new Random(seed);
        List<EngineCommand> cmds = new ArrayList<>(COMMANDS);
        long mid = 10_000;
        int newOrders = 0;
        for (int i = 0; i < COMMANDS; i++) {
            long ts = 1_000L * i;
            if (rnd.nextInt(20) == 0) mid = Math.max(50, mid + rnd.nextInt(41) - 20);
            int dice = rnd.nextInt(1000);
            long acc = rnd.nextInt(25);
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            long qty = 1 + rnd.nextInt(40);
            if (dice < 250 && newOrders > 0) {
                cmds.add(new CancelCommand(ts, 1 + rnd.nextInt(newOrders + 5)));   // a few never existed
                continue;
            }
            newOrders++;
            if (dice < 330) {
                cmds.add(NewOrderCommand.market(ts, acc, "c" + i, side, qty));
            } else if (dice < 345) {
                cmds.add(NewOrderCommand.limit(ts, acc, "c" + rnd.nextInt(i + 1), side, mid, qty));  // maybe duplicate
            } else if (dice < 350) {
                cmds.add(NewOrderCommand.limit(ts, acc, "c" + i, side, rnd.nextInt(3) - 1, qty - 1)); // invalid
            } else if (dice < 380) {
                long far = 100 + rnd.nextInt(50_000);
                cmds.add(NewOrderCommand.limit(ts, acc, "c" + i, side, Math.max(1, side == Side.BUY ? mid - far : mid + far), qty));
            } else if (dice < 385) {
                long extreme = rnd.nextBoolean() ? 1 + rnd.nextInt(3) : Long.MAX_VALUE - rnd.nextInt(3);
                cmds.add(NewOrderCommand.limit(ts, acc, "c" + i, side, extreme, qty));
            } else {
                long dist = rnd.nextInt(30) - 3;                                       // some cross the spread
                cmds.add(NewOrderCommand.limit(ts, acc, "c" + i, side, side == Side.BUY ? mid - dist : mid + dist, qty));
            }
        }
        return cmds;
    }

    private record Run(MatchingEngine engine, List<EngineEvent> events) {
        static Run of(OrderBook book) {
            List<EngineEvent> events = new ArrayList<>();
            return new Run(new MatchingEngine("DIFF", book, events::add), events);
        }
    }

    @ParameterizedTest(name = "seed={0}")
    @ValueSource(longs = {1, 7, 42, 2027, 31337})
    @DisplayName("Identical event sequences and book contents: TreeMap vs Array (default and tiny window)")
    void sameEventsAsReference(long seed) {
        List<Supplier<OrderBook>> candidates = List.of(ArrayOrderBook::new, () -> new ArrayOrderBook(4, 16));
        Run ref = Run.of(new TreeMapOrderBook());
        List<Run> runs = candidates.stream().map(s -> Run.of(s.get())).toList();
        List<EngineCommand> cmds = stream(seed);
        for (int i = 0; i < cmds.size(); i++) {
            EngineCommand c = cmds.get(i);
            send(ref.engine, c);
            for (Run r : runs) send(r.engine, c);
            if (i % 997 == 0 || i == cmds.size() - 1) {
                for (Run r : runs) {
                    assertEquals(ref.events.size(), r.events.size(), "event count differs after command " + i);
                    assertEquals(ref.events, r.events, "events differ by command " + i + " (" + r.engine.book() + ")");
                    sameBook(ref.engine.book(), r.engine.book(), i);
                }
            }
        }
        assertTrue(ref.events.size() > COMMANDS, "the stream should produce trades, rests and cancels");
    }

    private static void send(MatchingEngine e, EngineCommand c) {
        if (c instanceof NewOrderCommand o) e.submit(o); else e.cancel((CancelCommand) c);
    }

    private static void sameBook(OrderBook a, OrderBook b, int step) {
        assertEquals(a.orderCount(), b.orderCount(), "orderCount after " + step);
        for (Side s : Side.values()) {
            assertEquals(a.bestPrice(s), b.bestPrice(s), s + " best price after " + step);
            List<Long> levels = a.priceLevels(s);
            assertEquals(levels, b.priceLevels(s), s + " levels after " + step);
            for (long p : levels) {
                assertEquals(ids(a.ordersAt(s, p)), ids(b.ordersAt(s, p)), s + " " + p + " FIFO after " + step);
                assertEquals(a.quantityAt(s, p), b.quantityAt(s, p));
            }
        }
    }

    private static List<Long> ids(List<Order> orders) {
        return orders.stream().map(Order::orderId).toList();
    }
}
