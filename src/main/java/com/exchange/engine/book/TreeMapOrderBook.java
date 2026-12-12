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
 * Basit ve doğru referans defter. HIZ DEĞİL DOĞRULUK için var.
 * İleride yazacağın ArrayOrderBook'un doğru çalışıp çalışmadığını bununla karşılaştıracaksın.
 *
 * Veri yapısı (planda Karar 3):
 *   bids : fiyat -> o fiyattaki emirler (FIFO kuyruk). Büyükten küçüğe sıralı, firstKey() = en yüksek alış.
 *   asks : fiyat -> o fiyattaki emirler (FIFO kuyruk). Küçükten büyüğe sıralı, firstKey() = en düşük satış.
 *   ordersById : orderId -> emir. remove() ve get() için; yoksa iptal etmek için tüm defteri taraman gerekirdi.
 *
 * Bu üç yapı HER ZAMAN birbiriyle tutarlı olmalı: bir emri birinden çıkarıp diğerinden çıkarmayı unutmak en sık hata.
 *
 * Testler: OrderBookContractTest (TreeMapOrderBookTest üzerinden çalışır).
 *   Çalıştırmak için: mvn test -Dtest=TreeMapOrderBookTest
 */
public final class TreeMapOrderBook implements OrderBook {

    private final TreeMap<Long, ArrayDeque<Order>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, ArrayDeque<Order>> asks = new TreeMap<>();
    private final HashMap<Long, Order> ordersById = new HashMap<>();

    /** Taraf için doğru map'i döndürür. Bunu kullanırsan her metodu BUY/SELL için iki kez yazmazsın. */
    private TreeMap<Long, ArrayDeque<Order>> sideMap(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    @Override
    public void add(Order order) {
        if (ordersById.containsKey(order.orderId())) {
            throw new IllegalStateException("Emir zaten defterde: orderId=" + order.orderId());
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
        // Not: ArrayDeque.remove(obj) O(n). Referans sürüm için sorun değil; ArrayOrderBook'ta bunu O(1) yapacağız.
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
