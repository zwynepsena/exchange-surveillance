package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;
import com.exchange.engine.support.BookInvariants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The contract tests again with a 4-slot window that may grow to at most 16, so the contract also runs through the
 * re-centring, growing and far-level paths; plus direct tests of those paths.
 */
class SmallWindowArrayOrderBookTest extends OrderBookContractTest {

    @Override
    protected OrderBook newBook() {
        return new ArrayOrderBook(4, 16);
    }

    private long seq = 1;

    private Order limit(long id, Side side, long price) {
        return new Order(id, 100 + id, side, OrderType.LIMIT, price, 1, seq++);
    }

    @Test
    @DisplayName("A price outside the window grows it (never rejected); levels keep their orders")
    void growsInsteadOfRejecting() {
        ArrayOrderBook book = new ArrayOrderBook(4, 16);
        book.add(limit(1, Side.SELL, 100));
        book.add(limit(2, Side.SELL, 108));
        assertTrue(book.windowSize(Side.SELL) > 4, "the window should have grown");
        assertEquals(0, book.farLevels(Side.SELL));
        assertEquals(List.of(100L, 108L), book.priceLevels(Side.SELL));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("Beyond the maximum span a level goes to the far map; best price is still right on both sides")
    void farLevelsBeyondMaxSpan() {
        ArrayOrderBook book = new ArrayOrderBook(4, 16);
        book.add(limit(1, Side.BUY, 1_000));
        book.add(limit(2, Side.BUY, 5));                       // far below
        book.add(limit(3, Side.BUY, Long.MAX_VALUE - 10));     // far above: becomes the best bid
        assertEquals(2, book.farLevels(Side.BUY));
        assertEquals(Long.MAX_VALUE - 10, book.bestPrice(Side.BUY));
        assertEquals(List.of(Long.MAX_VALUE - 10, 1_000L, 5L), book.priceLevels(Side.BUY));
        assertEquals(3, book.pollBest(Side.BUY).orderId());
        assertEquals(1_000, book.bestPrice(Side.BUY));
        assertEquals(1, book.pollBest(Side.BUY).orderId());
        assertEquals(5, book.bestPrice(Side.BUY));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("An emptied window re-centres on a new price and pulls in far levels it now covers")
    void recentresWhenEmpty() {
        ArrayOrderBook book = new ArrayOrderBook(4, 16);
        book.add(limit(1, Side.SELL, 100));
        book.add(limit(2, Side.SELL, 10_000));                 // far
        book.add(limit(3, Side.SELL, 10_002));                 // far
        assertEquals(2, book.farLevels(Side.SELL));
        book.remove(1);                                        // window empty
        book.add(limit(4, Side.SELL, 10_001));                 // re-centre around 10_001
        assertEquals(0, book.farLevels(Side.SELL));
        assertEquals(List.of(10_000L, 10_001L, 10_002L), book.priceLevels(Side.SELL));
        BookInvariants.check(book);
    }
}
