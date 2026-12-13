package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Simple, correct reference book. It exists for CORRECTNESS, NOT SPEED.
 * A future ArrayOrderBook is checked against it.
 *
 * Data structure (decision 3 in the plan):
 *   bids : price -> orders at that price (FIFO queue). Sorted high to low, firstKey() = highest bid.
 *   asks : price -> orders at that price (FIFO queue). Sorted low to high, firstKey() = lowest ask.
 *   ordersById : orderId -> order. For remove() and get(); without it a cancel would have to scan the whole book.
 *
 * These three structures must ALWAYS agree: removing an order from one and forgetting the other is the most common bug.
 *
 * Tests: OrderBookContractTest (run through TreeMapOrderBookTest).
 *   To run: mvn test -Dtest=TreeMapOrderBookTest
 */
public final class TreeMapOrderBook implements OrderBook {

    private final TreeMap<Long, ArrayDeque<Order>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, ArrayDeque<Order>> asks = new TreeMap<>();
    private final HashMap<Long, Order> ordersById = new HashMap<>();

    /** Returns the map for a side, so no method has to be written twice for BUY and SELL. */
    private TreeMap<Long, ArrayDeque<Order>> sideMap(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    @Override
    public void add(Order order) {
        if (ordersById.containsKey(order.orderId())) {
            throw new IllegalStateException("Order already in the book: orderId=" + order.orderId());
        }
        sideMap(order.side())
                .computeIfAbsent(order.price(), p -> new ArrayDeque<>())
                .addLast(order);
        ordersById.put(order.orderId(), order);
    }

    @Override
    public long bestPrice(Side side) {
        TreeMap<Long, ArrayDeque<Order>> map = sideMap(side);
        return map.isEmpty() ? NO_PRICE : map.firstKey();
    }

    @Override
    public Order peekBest(Side side) {
        Map.Entry<Long, ArrayDeque<Order>> best = sideMap(side).firstEntry();
        return best == null ? null : best.getValue().peekFirst();
    }

    @Override
    public Order pollBest(Side side) {
        TreeMap<Long, ArrayDeque<Order>> map = sideMap(side);
        Map.Entry<Long, ArrayDeque<Order>> best = map.firstEntry();
        if (best == null) {
            return null;
        }
        ArrayDeque<Order> queue = best.getValue();
        Order order = queue.pollFirst();
        if (queue.isEmpty()) {
            map.remove(best.getKey());
        }
        ordersById.remove(order.orderId());
        return order;
    }

    @Override
    public Order remove(long orderId) {
        Order order = ordersById.remove(orderId);
        if (order == null) {
            return null;
        }
        // Note: ArrayDeque.remove(obj) is O(n). Fine for the reference version; ArrayOrderBook would make this O(1).
        TreeMap<Long, ArrayDeque<Order>> map = sideMap(order.side());
        ArrayDeque<Order> queue = map.get(order.price());
        queue.remove(order);
        if (queue.isEmpty()) {
            map.remove(order.price());
        }
        return order;
    }

    @Override
    public Order get(long orderId) {
        return ordersById.get(orderId);
    }

    @Override
    public long quantityAt(Side side, long price) {
        ArrayDeque<Order> queue = sideMap(side).get(price);
        if (queue == null) {
            return 0;
        }
        long total = 0;
        for (Order order : queue) {
            total += order.remainingQuantity();
        }
        return total;
    }

    @Override
    public List<Long> priceLevels(Side side) {
        return new ArrayList<>(sideMap(side).keySet());
    }

    @Override
    public List<Order> ordersAt(Side side, long price) {
        ArrayDeque<Order> queue = sideMap(side).get(price);
        return queue == null ? List.of() : new ArrayList<>(queue);
    }

    @Override
    public int orderCount() {
        return ordersById.size();
    }
}
