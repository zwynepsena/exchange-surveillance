package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.support.BookInvariants;
import com.exchange.engine.support.RecordingListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/**
 * MatchingEngine behaviour tests. Must pass with any OrderBook.
 * Account ids: 1 = Ayse, 2 = Burak, 3 = Can (for readability).
 */
public abstract class MatchingEngineContractTest {

    protected abstract OrderBook newBook();

    static final long AYSE = 1, BURAK = 2, CAN = 3;

    /** Symbol and command time are fixed in tests; separate tests check that the time is carried through. */
    static final String SYM = "BTC-TRY";
    static final long T = 1_700_000_000_000L;

    RecordingListener events;
    MatchingEngine engine;
    OrderBook book;

    @BeforeEach
    void setUp() {
        events = new RecordingListener();
        book = newBook();
        engine = new MatchingEngine(SYM, book, events);
    }

    /**
     * In tests every order automatically gets a clientOrderId: "c" + submission number. Since the engine also assigns
     * orderIds in submission order (rejected ones included), the n-th order's clientOrderId is cid(n).
     */
    long submissions;

    String nextCid() {
        return cid(++submissions);
    }

    static String cid(long orderId) {
        return "c" + orderId;
    }

    /** The test supplies the clientOrderId itself (for duplicate tests). The counter still advances. */
    long limit(long acc, String clientOrderId, com.exchange.engine.model.Side side, long price, long qty) {
        submissions++;
        return engine.submit(NewOrderCommand.limit(T, acc, clientOrderId, side, price, qty));
    }

    long market(long acc, String clientOrderId, com.exchange.engine.model.Side side, long qty) {
        submissions++;
        return engine.submit(NewOrderCommand.market(T, acc, clientOrderId, side, qty));
    }

    long limit(long acc, com.exchange.engine.model.Side side, long price, long qty) {
        return engine.submit(NewOrderCommand.limit(T, acc, nextCid(), side, price, qty));
    }

    long market(long acc, com.exchange.engine.model.Side side, long qty) {
        return engine.submit(NewOrderCommand.market(T, acc, nextCid(), side, qty));
    }

    List<TradeExecuted> trades() {
        return events.ofType(TradeExecuted.class);
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Resting (no match)")
    class Resting {

        @Test
        @DisplayName("LIMIT buy into an empty book: accepted and rests")
        void limitOnEmptyBookRests() {
            long id = limit(AYSE, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, id, AYSE, cid(id), BUY, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, T, id, BUY, 100, 10)
            ), events.all());
            assertEquals(100, book.bestPrice(BUY));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("No match if the bid is below the cheapest ask")
        void nonCrossingLimitDoesNotTrade() {
            limit(AYSE, SELL, 101, 10);
            limit(BURAK, BUY, 100, 10);

            assertTrue(trades().isEmpty());
            assertEquals(100, book.bestPrice(BUY));
            assertEquals(101, book.bestPrice(SELL));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Every order gets an increasing orderId and sequence")
        void idsAndSequencesIncrease() {
            long a = limit(AYSE, BUY, 100, 1);
            long b = limit(BURAK, BUY, 99, 1);
            assertTrue(b > a);
            List<OrderAccepted> acc = events.ofType(OrderAccepted.class);
            assertTrue(acc.get(1).sequence() > acc.get(0).sequence());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("LIMIT matching")
    class LimitMatching {

        @Test
        @DisplayName("Full match: both sides fill completely, the book empties")
        void fullMatch() {
            long sell = limit(AYSE, SELL, 100, 10);
            events.clear();
            long buy = limit(BURAK, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(SYM, T, 1, sell, buy, AYSE, BURAK, BUY, 100, 10)
            ), events.all());
            assertTrue(book.isEmpty(BUY));
            assertTrue(book.isEmpty(SELL));
            assertEquals(0, book.orderCount());
        }

        @Test
        @DisplayName("CRITICAL: the trade price is the price of the resting (maker) order")
        void tradePriceIsMakerPrice() {
            limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 105, 10);   // the buyer would pay 105 but the seller asks 100

            assertEquals(1, trades().size());
            assertEquals(100, trades().get(0).price(), "The trade must be at 100, not 105");
        }

        @Test
        @DisplayName("CRITICAL: on the sell side too, the trade price is the maker's price")
        void tradePriceIsMakerPriceSellSide() {
            limit(AYSE, BUY, 105, 10);
            limit(BURAK, SELL, 100, 10);  // the seller would take 100 but the buyer bids 105

            assertEquals(105, trades().get(0).price());
            assertEquals(SELL, trades().get(0).takerSide());
        }

        @Test
        @DisplayName("Partial match: the incoming order's remainder rests")
        void takerRemainderRests() {
            long sell = limit(AYSE, SELL, 100, 4);
            events.clear();
            long buy = limit(BURAK, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(SYM, T, 1, sell, buy, AYSE, BURAK, BUY, 100, 4),
                    new OrderRested(SYM, T, buy, BUY, 100, 6)
            ), events.all());
            assertTrue(book.isEmpty(SELL));
            assertEquals(6, book.quantityAt(BUY, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Partial match: the resting order's remainder keeps its place and priority")
        void makerRemainderStays() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 3);

            assertEquals(3, trades().get(0).quantity());
            assertEquals(7, book.quantityAt(SELL, 100));
            assertEquals(sell, book.peekBest(SELL).orderId());
            assertTrue(book.isEmpty(BUY));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Sweeping several levels: starts at the best price, stops at the limit")
        void sweepsMultipleLevels() {
            long s100 = limit(AYSE, SELL, 100, 10);
            long s101 = limit(AYSE, SELL, 101, 10);
            limit(AYSE, SELL, 102, 10);
            events.clear();
            long buy = limit(BURAK, BUY, 101, 25);

            assertEquals(List.of(
                    new TradeExecuted(SYM, T, 1, s100, buy, AYSE, BURAK, BUY, 100, 10),
                    new TradeExecuted(SYM, T, 2, s101, buy, AYSE, BURAK, BUY, 101, 10)
            ), trades());
            assertEquals(101, book.bestPrice(BUY), "The remaining 5 must rest at 101");
            assertEquals(5, book.quantityAt(BUY, 101));
            assertEquals(102, book.bestPrice(SELL));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Price-time priority: at the same price, first in matches first (FIFO)")
        void fifoAtSamePrice() {
            long first = limit(AYSE, SELL, 100, 10);
            long second = limit(BURAK, SELL, 100, 10);
            limit(CAN, BUY, 100, 15);

            assertEquals(2, trades().size());
            assertEquals(first, trades().get(0).makerOrderId());
            assertEquals(10, trades().get(0).quantity());
            assertEquals(second, trades().get(1).makerOrderId());
            assertEquals(5, trades().get(1).quantity());
            assertEquals(5, book.quantityAt(SELL, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Price beats time: a later but cheaper ask matches first")
        void priceBeatsTime() {
            limit(AYSE, SELL, 101, 10);           // arrived first but more expensive
            long cheap = limit(BURAK, SELL, 100, 10);
            limit(CAN, BUY, 101, 10);

            assertEquals(cheap, trades().get(0).makerOrderId());
            assertEquals(100, trades().get(0).price());
        }

        @Test
        @DisplayName("Every trade gets an increasing tradeId")
        void tradeIdsIncrease() {
            limit(AYSE, SELL, 100, 1);
            limit(AYSE, SELL, 100, 1);
            limit(BURAK, BUY, 100, 2);
            assertEquals(List.of(1L, 2L), trades().stream().map(TradeExecuted::tradeId).toList());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("MARKET orders")
    class Market {

        @Test
        @DisplayName("A market buy fills starting from the cheapest asks")
        void marketBuyTakesBestAsks() {
            long s100 = limit(AYSE, SELL, 100, 5);
            long s101 = limit(AYSE, SELL, 101, 5);
            events.clear();
            long buy = market(BURAK, BUY, 8);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.MARKET, 0, 8, 3),
                    new TradeExecuted(SYM, T, 1, s100, buy, AYSE, BURAK, BUY, 100, 5),
                    new TradeExecuted(SYM, T, 2, s101, buy, AYSE, BURAK, BUY, 101, 3)
            ), events.all());
            assertEquals(2, book.quantityAt(SELL, 101));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("A market sell fills starting from the highest bids")
        void marketSellTakesBestBids() {
            limit(AYSE, BUY, 99, 5);
            long b100 = limit(AYSE, BUY, 100, 5);
            market(BURAK, SELL, 5);

            assertEquals(b100, trades().get(0).makerOrderId());
            assertEquals(100, trades().get(0).price());
            assertEquals(99, book.bestPrice(BUY));
        }

        @Test
        @DisplayName("If liquidity runs out the remainder is CANCELLED and never rests")
        void marketRemainderIsCancelled() {
            limit(AYSE, SELL, 100, 3);
            events.clear();
            long buy = market(BURAK, BUY, 10);

            assertEquals(3, trades().get(0).quantity());
            assertEquals(List.of(new OrderCancelled(SYM, T, buy, 7, CancelReason.NO_LIQUIDITY)),
                    events.ofType(OrderCancelled.class));
            assertTrue(events.ofType(OrderRested.class).isEmpty());
            assertTrue(book.isEmpty(BUY), "A MARKET order must not rest");
            assertNull(book.get(buy));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Market order into an empty book: fully cancelled")
        void marketOnEmptyBook() {
            long buy = market(BURAK, BUY, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.MARKET, 0, 10, 1),
                    new OrderCancelled(SYM, T, buy, 10, CancelReason.NO_LIQUIDITY)
            ), events.all());
            assertEquals(0, book.orderCount());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Cancel")
    class Cancel {

        @Test
        @DisplayName("A resting order is cancelled and leaves the book")
        void cancelResting() {
            long id = limit(AYSE, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, id));

            assertEquals(List.of(new OrderCancelled(SYM, T, id, 10, CancelReason.USER_REQUESTED)), events.all());
            assertTrue(book.isEmpty(BUY));
            assertNull(book.get(id));
        }

        @Test
        @DisplayName("A cancelled order no longer matches")
        void cancelledOrderDoesNotTrade() {
            long sell = limit(AYSE, SELL, 100, 10);
            engine.cancel(new CancelCommand(T, sell));
            limit(BURAK, BUY, 100, 10);

            assertTrue(trades().isEmpty());
            assertEquals(100, book.bestPrice(BUY));
        }

        @Test
        @DisplayName("Cancelling a partially filled order cancels only the REMAINING quantity")
        void cancelPartiallyFilled() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 4);
            events.clear();
            engine.cancel(new CancelCommand(T, sell));

            assertEquals(List.of(new OrderCancelled(SYM, T, sell, 6, CancelReason.USER_REQUESTED)), events.all());
        }

        @Test
        @DisplayName("Cancelling a non-existent order: CancelRejected, book unchanged")
        void cancelUnknown() {
            limit(AYSE, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, 999));

            assertEquals(List.of(new CancelRejected(SYM, T, 999, RejectReason.UNKNOWN_ORDER)), events.all());
            assertEquals(1, book.orderCount());
        }

        @Test
        @DisplayName("Cancelling a fully filled order: CancelRejected")
        void cancelFilled() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, sell));

            assertEquals(List.of(new CancelRejected(SYM, T, sell, RejectReason.UNKNOWN_ORDER)), events.all());
        }

        @Test
        @DisplayName("Cancelling the same order twice: the second is rejected")
        void doubleCancel() {
            long id = limit(AYSE, BUY, 100, 10);
            engine.cancel(new CancelCommand(T, id));
            events.clear();
            engine.cancel(new CancelCommand(T, id));

            assertEquals(List.of(new CancelRejected(SYM, T, id, RejectReason.UNKNOWN_ORDER)), events.all());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Self-trade prevention")
    class SelfTrade {

        @Test
        @DisplayName("If the incoming order meets a resting order of the same account, no trade happens and the remainder is cancelled")
        void selfTradeOnFirstContact() {
            long sell = limit(AYSE, SELL, 100, 10);
            events.clear();
            long buy = limit(AYSE, BUY, 100, 5);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, AYSE, cid(buy), BUY, OrderType.LIMIT, 100, 5, 2),
                    new OrderCancelled(SYM, T, buy, 5, CancelReason.SELF_TRADE_PREVENTION)
            ), events.all());
            assertTrue(book.isEmpty(BUY), "The remainder of a LIMIT order stopped by self-trade must not rest");
            assertEquals(10, book.quantityAt(SELL, 100), "The resting order must be left untouched");
            assertEquals(sell, book.peekBest(SELL).orderId());
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("While sweeping it stops at its own order: earlier trades stand, only the remainder is cancelled")
        void selfTradeMidSweepKeepsEarlierTrades() {
            long other = limit(BURAK, SELL, 100, 4);
            long own = limit(AYSE, SELL, 100, 10);   // same level, behind BURAK
            long cheap = limit(CAN, SELL, 99, 3);
            events.clear();
            long buy = limit(AYSE, BUY, 101, 20);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, AYSE, cid(buy), BUY, OrderType.LIMIT, 101, 20, 4),
                    new TradeExecuted(SYM, T, 1, cheap, buy, CAN, AYSE, BUY, 99, 3),
                    new TradeExecuted(SYM, T, 2, other, buy, BURAK, AYSE, BUY, 100, 4),
                    new OrderCancelled(SYM, T, buy, 13, CancelReason.SELF_TRADE_PREVENTION)
            ), events.all());
            assertTrue(book.isEmpty(BUY));
            assertEquals(own, book.peekBest(SELL).orderId());
            assertEquals(10, book.quantityAt(SELL, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Applies to MARKET orders too; the cancel reason is SELF_TRADE_PREVENTION, not NO_LIQUIDITY")
        void selfTradeMarketOrder() {
            limit(AYSE, BUY, 100, 5);
            events.clear();
            long sell = market(AYSE, SELL, 5);

            assertTrue(trades().isEmpty());
            assertEquals(List.of(new OrderCancelled(SYM, T, sell, 5, CancelReason.SELF_TRADE_PREVENTION)),
                    events.ofType(OrderCancelled.class));
            assertEquals(5, book.quantityAt(BUY, 100));
            BookInvariants.check(book);
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Time and symbol")
    class TimeAndSymbol {

        @Test
        @DisplayName("Every event carries the time of the command that caused it and the engine's symbol")
        void eventsCarryCommandTimestamp() {
            long sell = engine.submit(NewOrderCommand.limit(1_000, AYSE, nextCid(), SELL, 100, 10));
            long buy = engine.submit(NewOrderCommand.limit(2_000, BURAK, nextCid(), BUY, 100, 4));
            engine.cancel(new CancelCommand(3_000, sell));

            assertEquals(List.of(
                    new OrderAccepted(SYM, 1_000, sell, AYSE, cid(sell), SELL, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, 1_000, sell, SELL, 100, 10),
                    new OrderAccepted(SYM, 2_000, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 4, 2),
                    new TradeExecuted(SYM, 2_000, 1, sell, buy, AYSE, BURAK, BUY, 100, 4),
                    new OrderCancelled(SYM, 3_000, sell, 6, CancelReason.USER_REQUESTED)
            ), events.all());
        }

        @Test
        @DisplayName("Priority follows sequence, not timestamp: an order with a later stamp that arrived first matches first")
        void priorityIgnoresTimestamp() {
            long first = engine.submit(NewOrderCommand.limit(5_000, AYSE, nextCid(), SELL, 100, 10));
            engine.submit(NewOrderCommand.limit(1_000, BURAK, nextCid(), SELL, 100, 10));   // earlier stamp, but arrived later
            limit(CAN, BUY, 100, 10);

            assertEquals(first, trades().get(0).makerOrderId());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("clientOrderId duplicate check (decision 13)")
    class ClientOrderIds {

        @Test
        @DisplayName("Same account + same clientOrderId: the second is rejected as DUPLICATE and touches neither book nor sequence")
        void duplicateSameAccountRejected() {
            long first = limit(AYSE, "x-1", BUY, 100, 10);
            events.clear();
            long second = limit(AYSE, "x-1", BUY, 101, 5);

            assertEquals(List.of(new OrderRejected(SYM, T, second, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
            assertEquals(1, book.orderCount());
            assertEquals(first, book.peekBest(BUY).orderId());

            limit(BURAK, BUY, 99, 1);
            assertEquals(2, events.ofType(OrderAccepted.class).get(0).sequence(),
                    "A rejected duplicate must not use a sequence number");
        }

        @Test
        @DisplayName("Different accounts may use the same clientOrderId")
        void differentAccountsMayShareId() {
            limit(AYSE, "x-1", BUY, 100, 10);
            limit(BURAK, "x-1", BUY, 100, 10);

            assertEquals(2, events.ofType(OrderAccepted.class).size());
            assertTrue(events.ofType(OrderRejected.class).isEmpty());
        }

        @Test
        @DisplayName("CRITICAL: a duplicate arriving AFTER the first order filled and left the book is still rejected")
        void duplicateAfterFullyFilledRejected() {
            limit(AYSE, "x-1", SELL, 100, 10);
            limit(BURAK, BUY, 100, 10);   // AYSE's order fills completely, the book empties
            assertEquals(0, book.orderCount());
            events.clear();

            long copy = limit(AYSE, "x-1", SELL, 100, 10);   // the resent duplicate

            assertEquals(List.of(new OrderRejected(SYM, T, copy, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
            assertEquals(0, book.orderCount(), "The duplicate must not rest");
        }

        @Test
        @DisplayName("An order accepted and immediately cancelled still uses up its id (MARKET, no liquidity)")
        void acceptedThenCancelledStillConsumesId() {
            market(AYSE, "m-1", BUY, 5);   // empty book: accepted + NO_LIQUIDITY cancel
            events.clear();

            long copy = market(AYSE, "m-1", BUY, 5);

            assertEquals(List.of(new OrderRejected(SYM, T, copy, AYSE, "m-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
        }

        @Test
        @DisplayName("A rejected (invalid) order does NOT use up the id: the corrected order is accepted with the same id, a later duplicate is rejected")
        void rejectedOrderDoesNotConsumeId() {
            long invalid = limit(AYSE, "x-1", BUY, 100, 0);    // quantity 0
            long fixed = limit(AYSE, "x-1", BUY, 100, 10);     // corrected order, same id
            long copy = limit(AYSE, "x-1", BUY, 100, 10);      // duplicate of the corrected order

            assertEquals(List.of(
                    new OrderRejected(SYM, T, invalid, AYSE, "x-1", RejectReason.INVALID_QUANTITY),
                    new OrderAccepted(SYM, T, fixed, AYSE, "x-1", BUY, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, T, fixed, BUY, 100, 10),
                    new OrderRejected(SYM, T, copy, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)
            ), events.all());
        }

        @Test
        @DisplayName("An order that is both invalid and a duplicate: validity is checked first (INVALID_QUANTITY)")
        void validationBeforeDuplicateCheck() {
            limit(AYSE, "x-1", BUY, 100, 10);
            events.clear();
            long bad = limit(AYSE, "x-1", BUY, 100, 0);

            assertEquals(List.of(new OrderRejected(SYM, T, bad, AYSE, "x-1", RejectReason.INVALID_QUANTITY)),
                    events.all());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Validation")
    class Validation {

        @Test
        @DisplayName("Rejected if the quantity is 0 or negative")
        void invalidQuantity() {
            long a = limit(AYSE, BUY, 100, 0);
            long b = market(AYSE, SELL, -5);

            assertEquals(List.of(
                    new OrderRejected(SYM, T, a, AYSE, cid(a), RejectReason.INVALID_QUANTITY),
                    new OrderRejected(SYM, T, b, AYSE, cid(b), RejectReason.INVALID_QUANTITY)
            ), events.all());
            assertEquals(0, book.orderCount());
        }

        @Test
        @DisplayName("A LIMIT order is rejected if the price is 0 or negative")
        void invalidPrice() {
            long a = limit(AYSE, BUY, 0, 10);
            long b = limit(AYSE, SELL, -1, 10);

            assertEquals(List.of(
                    new OrderRejected(SYM, T, a, AYSE, cid(a), RejectReason.INVALID_PRICE),
                    new OrderRejected(SYM, T, b, AYSE, cid(b), RejectReason.INVALID_PRICE)
            ), events.all());
        }

        @Test
        @DisplayName("A rejected order does not match and does not change the book")
        void rejectedOrderDoesNotTouchBook() {
            limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 0);

            assertTrue(trades().isEmpty());
            assertEquals(10, book.quantityAt(SELL, 100));
        }
    }
}
