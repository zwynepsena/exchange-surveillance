package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.List;

/**
 * Emir defteri: bekleyen LIMIT emirleri tutar. Eşleştirme YAPMAZ, sadece saklar ve sorgulanır.
 * Eşleştirme kararları MatchingEngine'dedir.
 *
 * Bu arayüzün iki uygulaması olacak:
 *   1. TreeMapOrderBook : basit, doğruluk referansı (A1)
 *   2. ArrayOrderBook   : hızlı, dizi tabanlı (Bölüm D, opsiyonel)
 * İkisi de aynı testleri geçmek zorunda.
 *
 * Sıralama kuralları:
 *   - BUY  (bid) tarafında en İYİ fiyat = en YÜKSEK fiyat
 *   - SELL (ask) tarafında en İYİ fiyat = en DÜŞÜK fiyat
 *   - Aynı fiyatta önce eklenen önce gelir (FIFO)
 */
public interface OrderBook {

    /** Taraf boşken bestPrice'ın döndürdüğü değer. Geçerli fiyatlar > 0 olduğu için 0 güvenli. */
    long NO_PRICE = 0L;

    /** Emri kendi tarafına, kendi fiyat seviyesinin SONUNA ekler. Aynı orderId zaten varsa IllegalStateException. */
    void add(Order order);

    /** Verilen taraftaki en iyi fiyat; taraf boşsa NO_PRICE. */
    long bestPrice(Side side);

    /** En iyi fiyat seviyesindeki İLK emir (silmeden); taraf boşsa null. */
    Order peekBest(Side side);

    /**
     * En iyi fiyat seviyesindeki ilk emri defterden çıkarır ve döndürür; taraf boşsa null.
     * O seviye boşalırsa seviye de silinmeli (yoksa bestPrice yanlış döner).
     */
    Order pollBest(Side side);

    /** orderId'li emri defterin neresinde olursa olsun çıkarır; yoksa null. Seviye boşalırsa silinir. */
    Order remove(long orderId);

    /** orderId'li emir (silmeden); yoksa null. */
    Order get(long orderId);

    /** Bir fiyat seviyesindeki toplam kalan miktar; seviye yoksa 0. */
    long quantityAt(Side side, long price);

    /** Bir taraftaki dolu fiyat seviyeleri, EN İYİDEN kötüye sıralı. (Test ve görüntüleme için; hızlı olması gerekmez.) */
    List<Long> priceLevels(Side side);

    /** Bir fiyat seviyesindeki emirler, FIFO sırasıyla (kopya liste). Seviye yoksa boş liste. */
    List<Order> ordersAt(Side side, long price);

    /** Defterdeki toplam emir sayısı (iki taraf). */
    int orderCount();

    default boolean isEmpty(Side side) {
        return bestPrice(side) == NO_PRICE;
    }
}
