package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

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

    private final String symbol;
    private final OrderBook book;
    private final EventListener listener;

    private long nextOrderId = 1;
    private long nextTradeId = 1;
    private long nextSequence = 1;

    /**
     * Kabul edilmiş (accountId, clientOrderId) çiftleri: tüm zamanlar (PLAN, Karar 13).
     * Yalnızca contains/add yapılır, ÜZERİNDE İTERASYON YAPILMAZ: HashSet sırası determinizmi etkilemez.
     * Ayrıca kaydedilmez; replay sırasında aynı komutlarla aynı küme yeniden oluşur.
     */
    private final Set<ClientOrderKey> acceptedClientOrderIds = new HashSet<>();

    private record ClientOrderKey(long accountId, String clientOrderId) {
    }

    public MatchingEngine(String symbol, OrderBook book, EventListener listener) {
        this.symbol = Objects.requireNonNull(symbol, "symbol");
        this.book = Objects.requireNonNull(book, "book");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    public String symbol() {
        return symbol;
    }

    public OrderBook book() {
        return book;
    }

    /**
     * Yeni bir emri işler ve ona verilen orderId'yi döndürür (reddedilse bile id verilir).
     *
     * Üretilen olaylar, SIRASIYLA (hepsi cmd.timestamp() ile damgalanır):
     *   Geçersizse: OrderRejected                                  (başka hiçbir şey olmaz)
     *     sıra: INVALID_QUANTITY → INVALID_PRICE → DUPLICATE_CLIENT_ORDER_ID
     *     reddedilen emir sequence tüketmez ve clientOrderId'yi HARCAMAZ (tekrar kullanılabilir)
     *   Geçerliyse: OrderAccepted
     *               → her eşleşme için TradeExecuted
     *               → self-trade'e takıldıysa:  OrderCancelled(SELF_TRADE_PREVENTION) (deftere EKLENMEZ)
     *               → LIMIT ve kalan > 0 ise:   OrderRested   (ve deftere eklenir)
     *               → MARKET ve kalan > 0 ise:  OrderCancelled(NO_LIQUIDITY) (deftere EKLENMEZ)
     */
    public long submit(NewOrderCommand cmd) {
        long orderId = nextOrderId++;
        long ts = cmd.timestamp();

        // 1 - Doğrulama. Reddedilen emir sequence tüketmez, deftere dokunmaz.
        if (cmd.quantity() <= 0) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(), RejectReason.INVALID_QUANTITY));
            return orderId;
        }
        if (cmd.type() == OrderType.LIMIT && cmd.price() <= 0) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(), RejectReason.INVALID_PRICE));
            return orderId;
        }

        ClientOrderKey key = new ClientOrderKey(cmd.accountId(), cmd.clientOrderId());
        if (acceptedClientOrderIds.contains(key)) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(),
                    RejectReason.DUPLICATE_CLIENT_ORDER_ID));
            return orderId;
        }

        // 2 - Kabul
        acceptedClientOrderIds.add(key);
        long price = cmd.type() == OrderType.MARKET ? 0L : cmd.price();
        Order order = new Order(orderId, cmd.accountId(), cmd.side(), cmd.type(),
                price, cmd.quantity(), nextSequence++);
        listener.onEvent(new OrderAccepted(symbol, ts, orderId, order.accountId(), cmd.clientOrderId(), order.side(), order.type(),
                order.price(), order.originalQuantity(), order.sequence()));

        // 3 - Eşleştirme
        boolean selfTradeStopped = match(order, ts);

        // 4 - Kalan miktar
        if (!order.isFilled()) {
            if (selfTradeStopped) {
                listener.onEvent(new OrderCancelled(symbol, ts, orderId, order.remainingQuantity(),
                        CancelReason.SELF_TRADE_PREVENTION));
            } else if (order.type() == OrderType.LIMIT) {
                book.add(order);
                listener.onEvent(new OrderRested(symbol, ts, orderId, order.side(), order.price(),
                        order.remainingQuantity()));
            } else {
                listener.onEvent(new OrderCancelled(symbol, ts, orderId, order.remainingQuantity(),
                        CancelReason.NO_LIQUIDITY));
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
     *     - maker aynı hesaba aitse DUR (self-trade önleme): o ana kadarki işlemler geçerli,
     *       taker'ın kalanını submit iptal eder, maker'a dokunulmaz
     *     - eşleşen miktar = ikisinin kalanının küçüğü
     *     - ikisine de fill(miktar)
     *     - TradeExecuted yayınla. FİYAT = MAKER'IN FİYATI (taker'ın değil!)
     *     - maker dolduysa defterden çıkar (pollBest)
     *
     * Dikkat: Kısmen dolan maker defterde YERİNDE kalır, sırasını kaybetmez.
     *
     * @return self-trade yüzünden durduysa true
     */
    private boolean match(Order taker, long ts) {
        Side opposite = taker.side().opposite();
        while (!taker.isFilled()
                && !book.isEmpty(opposite)
                && crosses(taker, book.bestPrice(opposite))) {
            Order maker = book.peekBest(opposite);
            if (maker.accountId() == taker.accountId()) {
                return true;
            }
            long qty = Math.min(taker.remainingQuantity(), maker.remainingQuantity());
            maker.fill(qty);
            taker.fill(qty);
            listener.onEvent(new TradeExecuted(symbol, ts, nextTradeId++,
                    maker.orderId(), taker.orderId(),
                    maker.accountId(), taker.accountId(),
                    taker.side(), maker.price(), qty));
            if (maker.isFilled()) {
                book.pollBest(opposite);
            }
        }
        return false;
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
        long ts = cmd.timestamp();
        Order removed = book.remove(cmd.orderId());
        if (removed == null) {
            listener.onEvent(new CancelRejected(symbol, ts, cmd.orderId(), RejectReason.UNKNOWN_ORDER));
            return;
        }
        listener.onEvent(new OrderCancelled(symbol, ts, removed.orderId(), removed.remainingQuantity(),
                CancelReason.USER_REQUESTED));
    }
}
