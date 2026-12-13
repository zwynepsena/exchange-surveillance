package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;
import com.exchange.engine.support.BookInvariants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests every OrderBook implementation must pass.
 * For a new book (e.g. ArrayOrderBook), extend this class and implement newBook().
 */
public abstract class OrderBookContractTest {

    protected abstract OrderBook newBook();

    private OrderBook book;
    private long seq = 1;

    @BeforeEach
    void setUp() {
        book = newBook();
        seq = 1;
    }

    private Order limit(long id, Side side, long price, long qty) {
        return new Order(id, 100 + id, side, OrderType.LIMIT, price, qty, seq++);
    }

    @Test
    @DisplayName("Empty book: no best price, peek/poll return null")
    void emptyBook() {
        for (Side s : Side.values()) {
            assertTrue(book.isEmpty(s));
            assertEquals(OrderBook.NO_PRICE, book.bestPrice(s));
            assertNull(book.peekBest(s));
            assertNull(book.pollBest(s));
        }
        assertEquals(0, book.orderCount());
        assertNull(book.get(1));
        assertNull(book.remove(1));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("Adding one order: right side, right best price")
    void addSingle() {
        Order o = limit(1, Side.BUY, 100, 5);
        book.add(o);
        assertEquals(100, book.bestPrice(Side.BUY));
        assertTrue(book.isEmpty(Side.SELL));
        assertSame(o, book.peekBest(Side.BUY));
        assertSame(o, book.get(1));
        assertEquals(5, book.quantityAt(Side.BUY, 100));
        assertEquals(1, book.orderCount());
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("On the BUY side the best price is the HIGHEST price")
    void bidBestIsHighest() {
        book.add(limit(1, Side.BUY, 99, 1));
        book.add(limit(2, Side.BUY, 101, 1));
        book.add(limit(3, Side.BUY, 100, 1));
        assertEquals(101, book.bestPrice(Side.BUY));
        assertEquals(List.of(101L, 100L, 99L), book.priceLevels(Side.BUY));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("On the SELL side the best price is the LOWEST price")
    void askBestIsLowest() {
        book.add(limit(1, Side.SELL, 101, 1));
        book.add(limit(2, Side.SELL, 99, 1));
        book.add(limit(3, Side.SELL, 100, 1));
        assertEquals(99, book.bestPrice(Side.SELL));
        assertEquals(List.of(99L, 100L, 101L), book.priceLevels(Side.SELL));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("FIFO at the same price: first added, first out")
    void fifoWithinLevel() {
        Order a = limit(1, Side.SELL, 100, 1);
        Order b = limit(2, Side.SELL, 100, 2);
        Order c = limit(3, Side.SELL, 100, 3);
        book.add(a); book.add(b); book.add(c);
        assertEquals(List.of(a, b, c), book.ordersAt(Side.SELL, 100));
        assertEquals(6, book.quantityAt(Side.SELL, 100));
        assertSame(a, book.pollBest(Side.SELL));
        assertSame(b, book.pollBest(Side.SELL));
        assertSame(c, book.pollBest(Side.SELL));
        assertNull(book.pollBest(Side.SELL));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("An emptied level is removed and the best price moves to the next level")
    void bestPriceMovesWhenLevelEmpties() {
        book.add(limit(1, Side.SELL, 100, 1));
        book.add(limit(2, Side.SELL, 105, 1));
        book.pollBest(Side.SELL);
        assertEquals(105, book.bestPrice(Side.SELL));
        assertEquals(List.of(105L), book.priceLevels(Side.SELL));
        assertEquals(0, book.quantityAt(Side.SELL, 100));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("remove: takes out an order from the middle of a level, order is preserved")
    void removeFromMiddle() {
        Order a = limit(1, Side.BUY, 100, 1);
        Order b = limit(2, Side.BUY, 100, 1);
        Order c = limit(3, Side.BUY, 100, 1);
        book.add(a); book.add(b); book.add(c);
        assertSame(b, book.remove(2));
        assertEquals(List.of(a, c), book.ordersAt(Side.BUY, 100));
        assertNull(book.get(2));
        assertEquals(2, book.orderCount());
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("remove: the level is removed when its last order goes")
    void removeLastInLevel() {
        book.add(limit(1, Side.BUY, 100, 1));
        book.add(limit(2, Side.BUY, 99, 1));
        book.remove(1);
        assertEquals(99, book.bestPrice(Side.BUY));
        assertEquals(List.of(99L), book.priceLevels(Side.BUY));
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("remove: returns null for a missing order, book unchanged")
    void removeUnknown() {
        book.add(limit(1, Side.BUY, 100, 1));
        assertNull(book.remove(42));
        assertEquals(1, book.orderCount());
        BookInvariants.check(book);
    }

    @Test
    @DisplayName("An order taken by pollBest can no longer be found with get()")
    void pollRemovesFromIndex() {
        book.add(limit(1, Side.SELL, 100, 1));
        book.pollBest(Side.SELL);
        assertNull(book.get(1));
        assertNull(book.remove(1));
        assertEquals(0, book.orderCount());
    }

    @Test
    @DisplayName("The same orderId cannot be added twice")
    void duplicateIdRejected() {
        book.add(limit(1, Side.BUY, 100, 1));
        assertThrows(IllegalStateException.class, () -> book.add(limit(1, Side.BUY, 101, 1)));
    }

    @Test
    @DisplayName("quantityAt shows the current remaining quantity after a partial fill")
    void quantityReflectsPartialFill() {
        Order o = limit(1, Side.SELL, 100, 10);
        book.add(o);
        o.fill(4);
        assertEquals(6, book.quantityAt(Side.SELL, 100));
    }
}
