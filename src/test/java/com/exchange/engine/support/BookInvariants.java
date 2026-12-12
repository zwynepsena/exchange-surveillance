package com.exchange.engine.support;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Defterin HER ZAMAN sağlaması gereken kurallar (plandaki "Kritik noktalar").
 * Herhangi bir adımdan sonra çağrılabilir.
 */
public final class BookInvariants {

    private BookInvariants() {}

    public static void check(OrderBook book) {
        // 1. Defter çaprazlanmaz: en yüksek alış < en düşük satış
        if (!book.isEmpty(Side.BUY) && !book.isEmpty(Side.SELL)) {
            assertTrue(book.bestPrice(Side.BUY) < book.bestPrice(Side.SELL),
                    "Defter çaprazlanmış: bid=" + book.bestPrice(Side.BUY) + " ask=" + book.bestPrice(Side.SELL));
        }

        int counted = 0;
        for (Side side : Side.values()) {
            List<Long> levels = book.priceLevels(side);

            // 2. Seviyeler en iyiden kötüye sıralı ve bestPrice ilk seviyeye eşit
            for (int i = 1; i < levels.size(); i++) {
                long prev = levels.get(i - 1), cur = levels.get(i);
                if (side == Side.BUY) assertTrue(prev > cur, "BUY seviyeleri azalan olmalı: " + levels);
                else assertTrue(prev < cur, "SELL seviyeleri artan olmalı: " + levels);
            }
            assertEquals(levels.isEmpty() ? OrderBook.NO_PRICE : levels.get(0), book.bestPrice(side),
                    side + " bestPrice ilk seviyeyle uyuşmuyor");

            for (long price : levels) {
                List<Order> orders = book.ordersAt(side, price);

                // 3. Boş seviye kalmaz
                assertFalse(orders.isEmpty(), side + " " + price + " seviyesi boş ama listede duruyor");

                long sum = 0;
                for (int i = 0; i < orders.size(); i++) {
                    Order o = orders.get(i);
                    // 4. Dolmuş (kalanı 0) emir defterde kalmaz
                    assertTrue(o.remainingQuantity() > 0, "Kalanı 0 olan emir defterde: " + o);
                    // 5. Emir doğru taraf ve fiyatta
                    assertEquals(side, o.side(), "Yanlış tarafta emir: " + o);
                    assertEquals(price, o.price(), "Yanlış seviyede emir: " + o);
                    // 6. FIFO: seviye içinde sequence artan
                    if (i > 0) assertTrue(orders.get(i - 1).sequence() < o.sequence(), "FIFO bozuk: " + orders);
                    // 7. get() ile bulunabiliyor
                    assertSame(o, book.get(o.orderId()), "get() emri bulamıyor: " + o);
                    sum += o.remainingQuantity();
                }
                // 8. quantityAt tutarlı
                assertEquals(sum, book.quantityAt(side, price), "quantityAt yanlış: " + side + " " + price);
                counted += orders.size();
            }
        }
        // 9. orderCount tutarlı
        assertEquals(counted, book.orderCount(), "orderCount yanlış");
    }
}
