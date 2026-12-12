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
 * tek bir thread bu motoru çağıracak (K2'de KafkaCommandConsumer içinde kuracağız). Bu sayede kilit kullanmıyoruz ve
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

        // 1 - Doğrulama. Reddedilen emir sequence tüketmez, deftere dokunmaz.
        if (cmd.quantity() <= 0) {
            listener.onEvent(new OrderRejected(orderId, cmd.accountId(), RejectReason.INVALID_QUANTITY));
            return orderId;
        }
        if (cmd.type() == OrderType.LIMIT && cmd.price() <= 0) {
            listener.onEvent(new OrderRejected(orderId, cmd.accountId(), RejectReason.INVALID_PRICE));
            return orderId;
        }

        // 2 - Kabul
        long price = cmd.type() == OrderType.MARKET ? 0L : cmd.price();
        Order order = new Order(orderId, cmd.accountId(), cmd.side(), cmd.type(),
                price, cmd.quantity(), nextSequence++);
        listener.onEvent(new OrderAccepted(orderId, order.accountId(), order.side(), order.type(),
                order.price(), order.originalQuantity(), order.sequence()));

        // 3 - Eşleştirme
        match(order);

        // 4 - Kalan miktar
        if (!order.isFilled()) {
            if (order.type() == OrderType.LIMIT) {
                book.add(order);
                listener.onEvent(new OrderRested(orderId, order.side(), order.price(), order.remainingQuantity()));
            } else {
                listener.onEvent(new OrderCancelled(orderId, order.remainingQuantity(), CancelReason.NO_LIQUIDITY));
            }
        }
        return orderId;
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
        Side opposite = taker.side().opposite();
        while (!taker.isFilled()
                && !book.isEmpty(opposite)
                && crosses(taker, book.bestPrice(opposite))) {
            Order maker = book.peekBest(opposite);
            long qty = Math.min(taker.remainingQuantity(), maker.remainingQuantity());
            maker.fill(qty);
            taker.fill(qty);
            listener.onEvent(new TradeExecuted(nextTradeId++,
                    maker.orderId(), taker.orderId(),
                    maker.accountId(), taker.accountId(),
                    taker.side(), maker.price(), qty));
            if (maker.isFilled()) {
                book.pollBest(opposite);
            }
        }
    }

    /**
     * Taker emri, karşı tarafın bu fiyatıyla eşleşebilir mi?
     *   MARKET → her zaman evet
     *   LIMIT BUY  → taker.price >= karşı fiyat   (alıcı en az o kadar vermeye razı mı?)
     *   LIMIT SELL → taker.price <= karşı fiyat   (satıcı en fazla o kadara razı mı?)
     */
    private boolean crosses(Order taker, long oppositeBestPrice) {
        if (taker.type() == OrderType.MARKET) {
            return true;
        }
        return taker.side() == Side.BUY
                ? taker.price() >= oppositeBestPrice
                : taker.price() <= oppositeBestPrice;
    }

    /**
     * Defterde bekleyen bir emri iptal eder.
     *   Emir defterde varsa: defterden çıkar, OrderCancelled(kalan miktar, USER_REQUESTED)
     *   Yoksa (hiç olmamış, dolmuş veya zaten iptal edilmiş): CancelRejected(UNKNOWN_ORDER)
     */
    public void cancel(CancelCommand cmd) {
        Order removed = book.remove(cmd.orderId());
        if (removed == null) {
            listener.onEvent(new CancelRejected(cmd.orderId(), RejectReason.UNKNOWN_ORDER));
            return;
        }
        listener.onEvent(new OrderCancelled(removed.orderId(), removed.remainingQuantity(), CancelReason.USER_REQUESTED));
    }
}
