package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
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
        // TODO:
        //  1. orderId zaten ordersById'de varsa IllegalStateException fırlat
        //  2. Emrin tarafındaki map'te, emrin fiyatı için kuyruk yoksa oluştur (ipucu: computeIfAbsent)
        //  3. Emri kuyruğun SONUNA ekle (FIFO)
        //  4. ordersById'ye ekle
        throw new UnsupportedOperationException("TODO: add");
    }

    @Override
    public long bestPrice(Side side) {
        // TODO: map boşsa NO_PRICE, değilse ilk anahtar (firstKey)
        throw new UnsupportedOperationException("TODO: bestPrice");
    }

    @Override
    public Order peekBest(Side side) {
        // TODO: en iyi seviyedeki kuyruğun ilk elemanı (silmeden). Taraf boşsa null.
        throw new UnsupportedOperationException("TODO: peekBest");
    }

    @Override
    public Order pollBest(Side side) {
        // TODO:
        //  1. Taraf boşsa null döndür
        //  2. En iyi seviyedeki kuyruğun ilk emrini çıkar
        //  3. Kuyruk boşaldıysa SEVİYEYİ de map'ten sil  ← unutulursa bestPrice yanlış döner
        //  4. ordersById'den de çıkar                      ← unutulursa get()/remove() hayalet emir bulur
        throw new UnsupportedOperationException("TODO: pollBest");
    }

    @Override
    public Order remove(long orderId) {
        // TODO:
        //  1. ordersById'den çıkar; yoksa null döndür
        //  2. Emrin tarafındaki map'ten, emrin fiyatındaki kuyruğu bul ve emri o kuyruktan çıkar
        //  3. Kuyruk boşaldıysa seviyeyi sil
        // Not: ArrayDeque.remove(obj) O(n). Referans sürüm için sorun değil; ArrayOrderBook'ta bunu O(1) yapacağız.
        throw new UnsupportedOperationException("TODO: remove");
    }

    @Override
    public Order get(long orderId) {
        // TODO
        throw new UnsupportedOperationException("TODO: get");
    }

    @Override
    public long quantityAt(Side side, long price) {
        // TODO: o seviyedeki emirlerin remainingQuantity toplamı; seviye yoksa 0
        throw new UnsupportedOperationException("TODO: quantityAt");
    }

    @Override
    public List<Long> priceLevels(Side side) {
        // TODO: map'in anahtarları, sırasıyla, YENİ bir listede (map zaten doğru sıralı)
        throw new UnsupportedOperationException("TODO: priceLevels");
    }

    @Override
    public List<Order> ordersAt(Side side, long price) {
        // TODO: o seviyedeki kuyruğun kopyası (new ArrayList<>(kuyruk)); seviye yoksa List.of()
        throw new UnsupportedOperationException("TODO: ordersAt");
    }

    @Override
    public int orderCount() {
        // TODO
        throw new UnsupportedOperationException("TODO: orderCount");
    }
}
