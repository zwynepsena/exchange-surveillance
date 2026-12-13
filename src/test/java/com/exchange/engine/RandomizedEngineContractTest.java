package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;
import com.exchange.engine.support.BookInvariants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Rastgele ama tekrarlanabilir (seed'li) binlerce emir gönderir ve HER adımdan sonra kuralları kontrol eder.
 * Elle yazılan testlerin aklına gelmeyen durumları yakalar.
 *
 * Bir seed'de hata çıkarsa: o seed'i tek başına çalıştır, hatanın olduğu adımı yazdır, küçük bir elle teste çevir.
 */
public abstract class RandomizedEngineContractTest {

    protected abstract OrderBook newBook();

    /** Her emrin hayat muhasebesi: original = filled + cancelled + (defterde kalan) olmalı. */
    private static final class Ledger {
        long original, filled, cancelled;
        OrderType type;
        Side side;
        long limitPrice;
        long accountId;
    }

    @ParameterizedTest(name = "seed={0}")
    @ValueSource(longs = {1, 2, 3, 42, 2027})
    @DisplayName("Rastgele 5.000 komut: kurallar her adımda korunur")
    void randomCommandsKeepInvariants(long seed) {
        Random rnd = new Random(seed);
        Map<Long, Ledger> ledgers = new HashMap<>();
        List<Long> knownIds = new ArrayList<>();
        List<long[]> sentOrders = new ArrayList<>();   // {accountId, adım}; clientOrderId = "r" + adım
        Set<String> acceptedKeys = new HashSet<>();     // kabul edilmiş "hesap|clientOrderId"
        int[] duplicatesRejected = {0};

        OrderBook book = newBook();
        long[] now = {0};
        MatchingEngine engine = new MatchingEngine("BTC-TRY", book, event -> {
            assertEquals("BTC-TRY", event.symbol());
            assertEquals(now[0], event.timestamp(), "Olay, komutun zamanını taşımalı");
            switch (event) {
                case OrderAccepted a -> {
                    Ledger l = new Ledger();
                    l.original = a.quantity(); l.type = a.type(); l.side = a.side(); l.limitPrice = a.price(); l.accountId = a.accountId();
                    assertNull(ledgers.put(a.orderId(), l), "Aynı orderId iki kez kabul edildi");
                    assertTrue(acceptedKeys.add(a.accountId() + "|" + a.clientOrderId()),
                            "Aynı (hesap, clientOrderId) iki kez kabul edildi: " + a);
                }
                case TradeExecuted t -> {
                    assertTrue(t.quantity() > 0, "Sıfır miktarlı işlem");
                    Ledger maker = ledgers.get(t.makerOrderId());
                    Ledger taker = ledgers.get(t.takerOrderId());
                    assertNotNull(maker); assertNotNull(taker);
                    assertNotEquals(maker.side, taker.side, "Aynı yöndeki emirler eşleşti");
                    assertNotEquals(maker.accountId, taker.accountId, "Self-trade gerçekleşti");
                    assertEquals(maker.limitPrice, t.price(), "İşlem fiyatı maker'ın fiyatı olmalı");
                    if (taker.type == OrderType.LIMIT) {
                        if (taker.side == Side.BUY) assertTrue(t.price() <= taker.limitPrice, "Alıcı limitinden pahalıya aldı");
                        else assertTrue(t.price() >= taker.limitPrice, "Satıcı limitinden ucuza sattı");
                    }
                    maker.filled += t.quantity();
                    taker.filled += t.quantity();
                }
                case OrderCancelled c -> ledgers.get(c.orderId()).cancelled += c.cancelledQuantity();
                case OrderRested r -> assertEquals(OrderType.LIMIT, ledgers.get(r.orderId()).type, "MARKET emir deftere yazıldı");
                case OrderRejected r -> {
                    if (r.reason() == RejectReason.DUPLICATE_CLIENT_ORDER_ID) {
                        assertTrue(acceptedKeys.contains(r.accountId() + "|" + r.clientOrderId()),
                                "Daha önce kabul edilmemiş id DUPLICATE ile reddedildi: " + r);
                        duplicatesRejected[0]++;
                    }
                }
                case CancelRejected r -> { }
            }
        });

        for (int step = 0; step < 5_000; step++) {
            now[0] = 1_000L * step;
            int dice = rnd.nextInt(100);
            if (dice < 20 && !knownIds.isEmpty()) {
                // %20 iptal (bazen artık defterde olmayan bir emir için)
                engine.cancel(new CancelCommand(now[0], knownIds.get(rnd.nextInt(knownIds.size()))));
            } else if (dice < 30) {
                // %10 piyasa emri
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                long acc = rnd.nextInt(10);
                sentOrders.add(new long[]{acc, step});
                knownIds.add(engine.submit(NewOrderCommand.market(now[0], acc, "r" + step, side, 1 + rnd.nextInt(50))));
            } else if (dice < 32) {
                // %2 geçersiz emir (id'si harcanmaz: sonra aynı id ile gelen geçerli emir kabul edilmeli)
                sentOrders.add(new long[]{1, step});
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], 1, "r" + step, Side.BUY, rnd.nextInt(2) - 1, rnd.nextInt(3) - 1)));
            } else if (dice < 37 && !sentOrders.isEmpty()) {
                // %5 daha önce gönderilmiş (hesap, clientOrderId) ile yeniden gönderim (ör. ağ hatası sonrası)
                long[] prev = sentOrders.get(rnd.nextInt(sentOrders.size()));
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], prev[0], "r" + prev[1], side,
                        90 + rnd.nextInt(21), 1 + rnd.nextInt(50))));
            } else {
                // geri kalanı: 90-110 arası fiyatlarla limit emir
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                long price = 90 + rnd.nextInt(21);
                long acc = rnd.nextInt(10);
                sentOrders.add(new long[]{acc, step});
                knownIds.add(engine.submit(NewOrderCommand.limit(now[0], acc, "r" + step, side, price, 1 + rnd.nextInt(50))));
            }

            BookInvariants.check(book);
        }

        assertTrue(duplicatesRejected[0] > 0, "Senaryo tekrar gönderim içermiyor; test boşuna yeşil olur");

        // Miktar korunumu: her emir için original = filled + cancelled + defterde kalan
        for (var e : ledgers.entrySet()) {
            Order resting = book.get(e.getKey());
            long remaining = resting == null ? 0 : resting.remainingQuantity();
            Ledger l = e.getValue();
            assertEquals(l.original, l.filled + l.cancelled + remaining,
                    "Miktar korunumu bozuk, orderId=" + e.getKey());
        }
    }
}
