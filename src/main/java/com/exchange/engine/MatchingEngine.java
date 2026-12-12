package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/**
 * Eşleştirme motoru. Tek bir sembol (ör. BTC/TRY) için çalışır.
 *
 * Bu sınıf thread-safe DEĞİL ve olmasına gerek yok: Planın Karar 4'üne göre her sembol için
 * tek bir thread bu motoru çağıracak (A3'te kuracağız). Bu sayede kilit kullanmıyoruz ve
 * aynı emir dizisi her zaman aynı sonucu veriyor (determinizm → replay mümkün).
 *
 * DETERMİNİZM KURALI: Bu sınıfta System.currentTimeMillis(), Random, HashMap iterasyon sırası
 * gibi şeylere bağlı mantık OLMAMALI.
 *
 * Testler: MatchingEngineContractTest ve RandomizedEngineContractTest.
 *   mvn test -Dtest=TreeMapMatchingEngineTest
 *   mvn test -Dtest=TreeMapRandomizedEngineTest
 */
public final class MatchingEngine {

    private final OrderBook book;
    private final EventListener listener;

    private long nextOrderId = 1;
    private long nextTradeId = 1;
    private long nextSequence = 1;

    public MatchingEngine(OrderBook book, EventListener listener) {
        this.book = book;
        this.listener = listener;
    }

    public OrderBook book() {
        return book;
    }

    /**
     * Yeni bir emri işler ve ona verilen orderId'yi döndürür (reddedilse bile id verilir).
     *
     * Üretilmesi gereken olaylar, SIRASIYLA:
     *   Geçersizse: OrderRejected                                  (başka hiçbir şey olmaz)
     *   Geçerliyse: OrderAccepted
     *               → her eşleşme için TradeExecuted
     *               → LIMIT ve kalan > 0 ise:  OrderRested   (ve deftere eklenir)
     *               → MARKET ve kalan > 0 ise: OrderCancelled(NO_LIQUIDITY) (deftere EKLENMEZ)
     */
    public long submit(NewOrderCommand cmd) {
        long orderId = nextOrderId++;

        // TODO 1 - Doğrulama:
        //   quantity <= 0                  → OrderRejected(INVALID_QUANTITY), return orderId
        //   LIMIT ve price <= 0            → OrderRejected(INVALID_PRICE),    return orderId
        //   (sequence'i SADECE kabul edilen emirlere ver, reddedilenler sırayı tüketmesin)

        // TODO 2 - Order nesnesini oluştur (MARKET ise price = 0), nextSequence++ ile sequence ver,
        //          OrderAccepted olayını yayınla: listener.onEvent(...)

        // TODO 3 - match(order) çağır

        // TODO 4 - Kalan miktar varsa: LIMIT → book.add + OrderRested ; MARKET → OrderCancelled(NO_LIQUIDITY)

        throw new UnsupportedOperationException("TODO: submit");
    }

    /**
     * Gelen (taker) emri, karşı taraftaki en iyi emirlerle (maker) eşleştirir.
     *
     * Döngü mantığı:
     *   taker dolmadığı sürece VE karşı taraf boş olmadığı sürece VE fiyatlar kesiştiği sürece:
     *     - karşı tarafın en iyi emrini al (peekBest)
     *     - eşleşen miktar = ikisinin kalanının küçüğü
     *     - ikisine de fill(miktar)
     *     - TradeExecuted yayınla. FİYAT = MAKER'IN FİYATI (taker'ın değil!)
     *     - maker dolduysa defterden çıkar (pollBest)
     *
     * Dikkat: Kısmen dolan maker defterde YERİNDE kalır, sırasını kaybetmez.
     */
    private void match(Order taker) {
        // TODO
        throw new UnsupportedOperationException("TODO: match");
    }

    /**
     * Taker emri, karşı tarafın bu fiyatıyla eşleşebilir mi?
     *   MARKET → her zaman evet
     *   LIMIT BUY  → taker.price >= karşı fiyat   (alıcı en az o kadar vermeye razı mı?)
     *   LIMIT SELL → taker.price <= karşı fiyat   (satıcı en fazla o kadara razı mı?)
     */
    private boolean crosses(Order taker, long oppositeBestPrice) {
        // TODO
        throw new UnsupportedOperationException("TODO: crosses");
    }

    /**
     * Defterde bekleyen bir emri iptal eder.
     *   Emir defterde varsa: defterden çıkar, OrderCancelled(kalan miktar, USER_REQUESTED)
     *   Yoksa (hiç olmamış, dolmuş veya zaten iptal edilmiş): CancelRejected(UNKNOWN_ORDER)
     */
    public void cancel(CancelCommand cmd) {
        // TODO
        throw new UnsupportedOperationException("TODO: cancel");
    }
}
