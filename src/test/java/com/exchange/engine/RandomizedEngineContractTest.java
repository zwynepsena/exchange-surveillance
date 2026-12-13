package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;
import com.exchange.engine.support.BookInvariants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Sends thousands of random but reproducible (seeded) orders and checks the rules after EVERY step.
 * Catches cases hand-written tests do not think of.
 *
 * If a seed fails: run that seed alone, print the failing step, and turn it into a small hand-written test.
 */
public abstract class RandomizedEngineContractTest {

    protected abstract OrderBook newBook();

    /** Lifetime ledger of each order: original must equal filled + cancelled + (remaining in the book). */
    private static final class Ledger {
        long original, filled, cancelled;
        OrderType type;
        Side side;
        long limitPrice;
        long accountId;
    }

    @ParameterizedTest(name = "seed={0}")
    @ValueSource(longs = {1, 2, 3, 42, 2027})
    @DisplayName("5,000 random commands: the rules hold at every step")
    void randomCommandsKeepInvariants(long seed) {
        Random rnd = new Random(seed);
        Map<Long, Ledger> ledgers = new HashMap<>();
        List<Long> knownIds = new ArrayList<>();
        List<long[]> sentOrders = new ArrayList<>();   // {accountId, step}; clientOrderId = "r" + step
        Set<String> acceptedKeys = new HashSet<>();     // accepted "account|clientOrderId"
        int[] duplicatesRejected = {0};

        OrderBook book = newBook();
        long[] now = {0};
        MatchingEngine engine = new MatchingEngine("BTC-TRY", book, event -> {
            assertEquals("BTC-TRY", event.symbol());
            assertEquals(now[0], event.timestamp(), "The event must carry the command's time");
            switch (event) {
                case OrderAccepted a -> {
                    Ledger l = new Ledger();
                    l.original = a.quantity(); l.type = a.type(); l.side = a.side(); l.limitPrice = a.price(); l.accountId = a.accountId();
                    assertNull(ledgers.put(a.orderId(), l), "The same orderId was accepted twice");
                    assertTrue(acceptedKeys.add(a.accountId() + "|" + a.clientOrderId()),
                            "The same (account, clientOrderId) was accepted twice: " + a);
                }
                case TradeExecuted t -> {
                    assertTrue(t.quantity() > 0, "Trade with zero quantity");
                    Ledger maker = ledgers.get(t.makerOrderId());
                    Ledger taker = ledgers.get(t.takerOrderId());
                    assertNotNull(maker); assertNotNull(taker);
                    assertNotEquals(maker.side, taker.side, "Orders on the same side matched");
                    assertNotEquals(maker.accountId, taker.accountId, "A self-trade happened");
                    assertEquals(maker.limitPrice, t.price(), "The trade price must be the maker's price");
                    if (taker.type == OrderType.LIMIT) {
                        if (taker.side == Side.BUY) assertTrue(t.price() <= taker.limitPrice, "The buyer paid more than its limit");
                        else assertTrue(t.price() >= taker.limitPrice, "The seller sold below its limit");
                    }
                    maker.filled += t.quantity();
                    taker.filled += t.quantity();
                }
                case OrderCancelled c -> ledgers.get(c.orderId()).cancelled += c.cancelledQuantity();
                case OrderRested r -> assertEquals(OrderType.LIMIT, ledgers.get(r.orderId()).type, "A MARKET order rested");
                case OrderRejected r -> {
                    if (r.reason() == RejectReason.DUPLICATE_CLIENT_ORDER_ID) {
                        assertTrue(acceptedKeys.contains(r.accountId() + "|" + r.clientOrderId()),
                                "An id never accepted before was rejected as DUPLICATE: " + r);
                        duplicatesRejected[0]++;
                    }
                }
                case CancelRejected r -> { }
            }
        });

        for (int step = 0; step < 5_000; step++) {
            now[0] = 1_000L * step;
            int dice = rnd.nextInt(100);
            if (dice < 20 && !knownIds.isEmpty()) {
                // 20% cancels (sometimes for an order no longer in the book)
                engine.cancel(new CancelCommand(now[0], knownIds.get(rnd.nextInt(knownIds.size()))));
            } else if (dice < 30) {
                // 10% market orders
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                long acc = rnd.nextInt(10);
                sentOrders.add(new long[]{acc, step});
                knownIds.add(engine.submit(NewOrderCommand.market(now[0], acc, "r" + step, side, 1 + rnd.nextInt(50))));
            } else if (dice < 32) {
                // 2% invalid orders (the id is not used up: a later valid order with the same id must be accepted)
                sentOrders.add(new long[]{1, step});
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], 1, "r" + step, Side.BUY, rnd.nextInt(2) - 1, rnd.nextInt(3) - 1)));
            } else if (dice < 37 && !sentOrders.isEmpty()) {
                // 5% resends of an earlier (account, clientOrderId) (e.g. after a network error)
                long[] prev = sentOrders.get(rnd.nextInt(sentOrders.size()));
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], prev[0], "r" + prev[1], side,
                        90 + rnd.nextInt(21), 1 + rnd.nextInt(50))));
            } else {
                // the rest: limit orders priced between 90 and 110
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                long price = 90 + rnd.nextInt(21);
                long acc = rnd.nextInt(10);
                sentOrders.add(new long[]{acc, step});
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], acc, "r" + step, side, price, 1 + rnd.nextInt(50))));
            }

            BookInvariants.check(book);
        }

        assertTrue(duplicatesRejected[0] > 0, "The scenario contains no resends; the test would pass for nothing");

        // Quantity conservation: for every order original = filled + cancelled + remaining in the book
        for (var e : ledgers.entrySet()) {
            Order resting = book.get(e.getKey());
            long remaining = resting == null ? 0 : resting.remainingQuantity();
            Ledger l = e.getValue();
            assertEquals(l.original, l.filled + l.cancelled + remaining,
                    "Quantity conservation broken, orderId=" + e.getKey());
        }
    }
}
