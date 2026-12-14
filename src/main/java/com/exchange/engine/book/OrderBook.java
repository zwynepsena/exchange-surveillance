package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.List;

/**
 * Order book: holds resting LIMIT orders. It does NOT match; it only stores orders and answers queries.
 * Matching decisions live in MatchingEngine.
 *
 * Two implementations:
 *   1. TreeMapOrderBook : simple, the correctness reference (A1)
 *   2. ArrayOrderBook   : fast, a tick-indexed array per side (part D); the engine's default (OrderBooks)
 * Both pass the same contract tests, and OrderBookDifferentialTest checks that they produce identical events.
 *
 * Ordering rules:
 *   - On the BUY (bid) side the BEST price = the HIGHEST price
 *   - On the SELL (ask) side the BEST price = the LOWEST price
 *   - At the same price, first in is first out (FIFO)
 */
public interface OrderBook {

    /** What bestPrice returns for an empty side. Valid prices are > 0, so 0 is safe. */
    long NO_PRICE = 0L;

    /** Adds the order to the END of its price level on its side. IllegalStateException if the orderId is already present. */
    void add(Order order);

    /** The best price on the given side; NO_PRICE if the side is empty. */
    long bestPrice(Side side);

    /** The FIRST order at the best price level (without removing it); null if the side is empty. */
    Order peekBest(Side side);

    /**
     * Removes and returns the first order at the best price level; null if the side is empty.
     * If the level becomes empty it must be removed too (otherwise bestPrice is wrong).
     */
    Order pollBest(Side side);

    /** Removes the order with this orderId wherever it is in the book; null if absent. An emptied level is removed. */
    Order remove(long orderId);

    /** The order with this orderId (without removing it); null if absent. */
    Order get(long orderId);

    /** Total remaining quantity at a price level; 0 if there is no such level. */
    long quantityAt(Side side, long price);

    /** The non-empty price levels on a side, ordered from BEST to worst. (For tests and display; need not be fast.) */
    List<Long> priceLevels(Side side);

    /** The orders at a price level in FIFO order (a copy). Empty list if there is no such level. */
    List<Order> ordersAt(Side side, long price);

    /** Total number of orders in the book (both sides). */
    int orderCount();

    default boolean isEmpty(Side side) {
        return bestPrice(side) == NO_PRICE;
    }
}
