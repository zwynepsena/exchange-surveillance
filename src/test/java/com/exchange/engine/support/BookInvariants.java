package com.exchange.engine.support;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Rules the book must ALWAYS satisfy (the "critical points" in the plan).
 * Can be called after any step.
 */
public final class BookInvariants {

    private BookInvariants() {}

    public static void check(OrderBook book) {
        // 1. The book is never crossed: highest bid < lowest ask
        if (!book.isEmpty(Side.BUY) && !book.isEmpty(Side.SELL)) {
            assertTrue(book.bestPrice(Side.BUY) < book.bestPrice(Side.SELL),
                    "Book is crossed: bid=" + book.bestPrice(Side.BUY) + " ask=" + book.bestPrice(Side.SELL));
        }

        int counted = 0;
        for (Side side : Side.values()) {
            List<Long> levels = book.priceLevels(side);

            // 2. Levels are ordered best to worst and bestPrice equals the first level
            for (int i = 1; i < levels.size(); i++) {
                long prev = levels.get(i - 1), cur = levels.get(i);
                if (side == Side.BUY) assertTrue(prev > cur, "BUY levels must be descending: " + levels);
                else assertTrue(prev < cur, "SELL levels must be ascending: " + levels);
            }
            assertEquals(levels.isEmpty() ? OrderBook.NO_PRICE : levels.get(0), book.bestPrice(side),
                    side + " bestPrice does not match the first level");

            for (long price : levels) {
                List<Order> orders = book.ordersAt(side, price);

                // 3. No empty levels remain
                assertFalse(orders.isEmpty(), side + " " + price + " level is empty but still listed");

                long sum = 0;
                for (int i = 0; i < orders.size(); i++) {
                    Order o = orders.get(i);
                    // 4. No filled order (remaining 0) stays in the book
                    assertTrue(o.remainingQuantity() > 0, "Order with 0 remaining in the book: " + o);
                    // 5. Each order is on the right side and price
                    assertEquals(side, o.side(), "Order on the wrong side: " + o);
                    assertEquals(price, o.price(), "Order at the wrong level: " + o);
                    // 6. FIFO: sequence increases within a level
                    if (i > 0) assertTrue(orders.get(i - 1).sequence() < o.sequence(), "FIFO bozuk: " + orders);
                    // 7. Findable with get()
                    assertSame(o, book.get(o.orderId()), "get() cannot find the order: " + o);
                    sum += o.remainingQuantity();
                }
                // 8. quantityAt is consistent
                assertEquals(sum, book.quantityAt(side, price), "quantityAt is wrong: " + side + " " + price);
                counted += orders.size();
            }
        }
        // 9. orderCount is consistent
        assertEquals(counted, book.orderCount(), "orderCount is wrong");
    }
}
