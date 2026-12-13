package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.support.BookInvariants;
import com.exchange.engine.support.RecordingListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/**
 * MatchingEngine davranış testleri. Herhangi bir OrderBook ile çalışmalı.
 * Hesap id'leri: 1 = Ayşe, 2 = Burak, 3 = Can (okunurluk için).
 */
public abstract class MatchingEngineContractTest {

    protected abstract OrderBook newBook();

    static final long AYSE = 1, BURAK = 2, CAN = 3;

    /** Testlerde sembol ve komut zamanı sabit; zamanın taşındığını ayrı testler kontrol eder. */
    static final String SYM = "BTC-TRY";
    static final long T = 1_700_000_000_000L;

    RecordingListener events;
    MatchingEngine engine;
    OrderBook book;

    @BeforeEach
    void setUp() {
        events = new RecordingListener();
        book = newBook();
        engine = new MatchingEngine(SYM, book, events);
    }

    /**
     * Testlerde her emir otomatik bir clientOrderId alır: "c" + gönderim sırası. Motor da orderId'yi gönderim
     * sırasıyla verdiği için (reddedilenler dahil) n. emrin clientOrderId'si cid(n) olur.
     */
    long submissions;

    String nextCid() {
        return cid(++submissions);
    }

    static String cid(long orderId) {
        return "c" + orderId;
    }

    /** clientOrderId'yi test kendisi verir (tekrar testleri için). Sayaç yine ilerler. */
    long limit(long acc, String clientOrderId, com.exchange.engine.model.Side side, long price, long qty) {
        submissions++;
        return engine.submit(NewOrderCommand.limit(T, acc, clientOrderId, side, price, qty));
    }

    long market(long acc, String clientOrderId, com.exchange.engine.model.Side side, long qty) {
        submissions++;
        return engine.submit(NewOrderCommand.market(T, acc, clientOrderId, side, qty));
    }

    long limit(long acc, com.exchange.engine.model.Side side, long price, long qty) {
        return engine.submit(NewOrderCommand.limit(T, acc, nextCid(), side, price, qty));
    }

    long market(long acc, com.exchange.engine.model.Side side, long qty) {
        return engine.submit(NewOrderCommand.market(T, acc, nextCid(), side, qty));
    }

    List<TradeExecuted> trades() {
        return events.ofType(TradeExecuted.class);
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Deftere yazma (eşleşme yok)")
    class Resting {

        @Test
        @DisplayName("Boş deftere LIMIT alış: kabul edilir ve deftere yazılır")
        void limitOnEmptyBookRests() {
            long id = limit(AYSE, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, id, AYSE, cid(id), BUY, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, T, id, BUY, 100, 10)
            ), events.all());
            assertEquals(100, book.bestPrice(BUY));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Alış fiyatı en ucuz satıştan düşükse eşleşme olmaz")
        void nonCrossingLimitDoesNotTrade() {
            limit(AYSE, SELL, 101, 10);
            limit(BURAK, BUY, 100, 10);

            assertTrue(trades().isEmpty());
            assertEquals(100, book.bestPrice(BUY));
            assertEquals(101, book.bestPrice(SELL));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Her emre artan orderId ve sequence verilir")
        void idsAndSequencesIncrease() {
            long a = limit(AYSE, BUY, 100, 1);
            long b = limit(BURAK, BUY, 99, 1);
            assertTrue(b > a);
            List<OrderAccepted> acc = events.ofType(OrderAccepted.class);
            assertTrue(acc.get(1).sequence() > acc.get(0).sequence());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("LIMIT eşleşme")
    class LimitMatching {

        @Test
        @DisplayName("Tam eşleşme: iki taraf da tamamen dolar, defter boşalır")
        void fullMatch() {
            long sell = limit(AYSE, SELL, 100, 10);
            events.clear();
            long buy = limit(BURAK, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(SYM, T, 1, sell, buy, AYSE, BURAK, BUY, 100, 10)
            ), events.all());
            assertTrue(book.isEmpty(BUY));
            assertTrue(book.isEmpty(SELL));
            assertEquals(0, book.orderCount());
        }

        @Test
        @DisplayName("KRİTİK: İşlem fiyatı defterde bekleyen (maker) emrin fiyatıdır")
        void tradePriceIsMakerPrice() {
            limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 105, 10);   // alıcı 105'e razı ama satıcı 100 istiyor

            assertEquals(1, trades().size());
            assertEquals(100, trades().get(0).price(), "İşlem 100'den olmalı, 105'ten değil");
        }

        @Test
        @DisplayName("KRİTİK: Satış tarafında da işlem fiyatı maker'ın fiyatıdır")
        void tradePriceIsMakerPriceSellSide() {
            limit(AYSE, BUY, 105, 10);
            limit(BURAK, SELL, 100, 10);  // satıcı 100'e razı ama alıcı 105 veriyor

            assertEquals(105, trades().get(0).price());
            assertEquals(SELL, trades().get(0).takerSide());
        }

        @Test
        @DisplayName("Kısmi eşleşme: gelen emrin kalanı deftere yazılır")
        void takerRemainderRests() {
            long sell = limit(AYSE, SELL, 100, 4);
            events.clear();
            long buy = limit(BURAK, BUY, 100, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(SYM, T, 1, sell, buy, AYSE, BURAK, BUY, 100, 4),
                    new OrderRested(SYM, T, buy, BUY, 100, 6)
            ), events.all());
            assertTrue(book.isEmpty(SELL));
            assertEquals(6, book.quantityAt(BUY, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Kısmi eşleşme: defterdeki emrin kalanı yerinde ve sırasında kalır")
        void makerRemainderStays() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 3);

            assertEquals(3, trades().get(0).quantity());
            assertEquals(7, book.quantityAt(SELL, 100));
            assertEquals(sell, book.peekBest(SELL).orderId());
            assertTrue(book.isEmpty(BUY));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Birden çok seviyeyi süpürme: en iyi fiyattan başlar, limitte durur")
        void sweepsMultipleLevels() {
            long s100 = limit(AYSE, SELL, 100, 10);
            long s101 = limit(AYSE, SELL, 101, 10);
            limit(AYSE, SELL, 102, 10);
            events.clear();
            long buy = limit(BURAK, BUY, 101, 25);

            assertEquals(List.of(
                    new TradeExecuted(SYM, T, 1, s100, buy, AYSE, BURAK, BUY, 100, 10),
                    new TradeExecuted(SYM, T, 2, s101, buy, AYSE, BURAK, BUY, 101, 10)
            ), trades());
            assertEquals(101, book.bestPrice(BUY), "Kalan 5 adet 101'den deftere yazılmalı");
            assertEquals(5, book.quantityAt(BUY, 101));
            assertEquals(102, book.bestPrice(SELL));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Fiyat-zaman önceliği: aynı fiyatta önce gelen önce eşleşir (FIFO)")
        void fifoAtSamePrice() {
            long first = limit(AYSE, SELL, 100, 10);
            long second = limit(BURAK, SELL, 100, 10);
            limit(CAN, BUY, 100, 15);

            assertEquals(2, trades().size());
            assertEquals(first, trades().get(0).makerOrderId());
            assertEquals(10, trades().get(0).quantity());
            assertEquals(second, trades().get(1).makerOrderId());
            assertEquals(5, trades().get(1).quantity());
            assertEquals(5, book.quantityAt(SELL, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Fiyat önceliği zamandan önce gelir: sonradan gelen ama daha ucuz satış önce eşleşir")
        void priceBeatsTime() {
            limit(AYSE, SELL, 101, 10);           // önce geldi ama pahalı
            long cheap = limit(BURAK, SELL, 100, 10);
            limit(CAN, BUY, 101, 10);

            assertEquals(cheap, trades().get(0).makerOrderId());
            assertEquals(100, trades().get(0).price());
        }

        @Test
        @DisplayName("Her işleme artan tradeId verilir")
        void tradeIdsIncrease() {
            limit(AYSE, SELL, 100, 1);
            limit(AYSE, SELL, 100, 1);
            limit(BURAK, BUY, 100, 2);
            assertEquals(List.of(1L, 2L), trades().stream().map(TradeExecuted::tradeId).toList());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("MARKET emirler")
    class Market {

        @Test
        @DisplayName("Piyasa alışı en ucuz satışlardan başlayarak dolar")
        void marketBuyTakesBestAsks() {
            long s100 = limit(AYSE, SELL, 100, 5);
            long s101 = limit(AYSE, SELL, 101, 5);
            events.clear();
            long buy = market(BURAK, BUY, 8);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.MARKET, 0, 8, 3),
                    new TradeExecuted(SYM, T, 1, s100, buy, AYSE, BURAK, BUY, 100, 5),
                    new TradeExecuted(SYM, T, 2, s101, buy, AYSE, BURAK, BUY, 101, 3)
            ), events.all());
            assertEquals(2, book.quantityAt(SELL, 101));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Piyasa satışı en yüksek alışlardan başlayarak dolar")
        void marketSellTakesBestBids() {
            limit(AYSE, BUY, 99, 5);
            long b100 = limit(AYSE, BUY, 100, 5);
            market(BURAK, SELL, 5);

            assertEquals(b100, trades().get(0).makerOrderId());
            assertEquals(100, trades().get(0).price());
            assertEquals(99, book.bestPrice(BUY));
        }

        @Test
        @DisplayName("Karşılık yetmezse kalan kısım İPTAL edilir, asla deftere yazılmaz")
        void marketRemainderIsCancelled() {
            limit(AYSE, SELL, 100, 3);
            events.clear();
            long buy = market(BURAK, BUY, 10);

            assertEquals(3, trades().get(0).quantity());
            assertEquals(List.of(new OrderCancelled(SYM, T, buy, 7, CancelReason.NO_LIQUIDITY)),
                    events.ofType(OrderCancelled.class));
            assertTrue(events.ofType(OrderRested.class).isEmpty());
            assertTrue(book.isEmpty(BUY), "MARKET emir deftere yazılmamalı");
            assertNull(book.get(buy));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Boş deftere piyasa emri: tamamı iptal edilir")
        void marketOnEmptyBook() {
            long buy = market(BURAK, BUY, 10);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, BURAK, cid(buy), BUY, OrderType.MARKET, 0, 10, 1),
                    new OrderCancelled(SYM, T, buy, 10, CancelReason.NO_LIQUIDITY)
            ), events.all());
            assertEquals(0, book.orderCount());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("İptal")
    class Cancel {

        @Test
        @DisplayName("Bekleyen emir iptal edilir ve defterden çıkar")
        void cancelResting() {
            long id = limit(AYSE, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, id));

            assertEquals(List.of(new OrderCancelled(SYM, T, id, 10, CancelReason.USER_REQUESTED)), events.all());
            assertTrue(book.isEmpty(BUY));
            assertNull(book.get(id));
        }

        @Test
        @DisplayName("İptal edilen emirle artık eşleşme olmaz")
        void cancelledOrderDoesNotTrade() {
            long sell = limit(AYSE, SELL, 100, 10);
            engine.cancel(new CancelCommand(T, sell));
            limit(BURAK, BUY, 100, 10);

            assertTrue(trades().isEmpty());
            assertEquals(100, book.bestPrice(BUY));
        }

        @Test
        @DisplayName("Kısmen dolmuş emir iptal edilince sadece KALAN miktar iptal edilir")
        void cancelPartiallyFilled() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 4);
            events.clear();
            engine.cancel(new CancelCommand(T, sell));

            assertEquals(List.of(new OrderCancelled(SYM, T, sell, 6, CancelReason.USER_REQUESTED)), events.all());
        }

        @Test
        @DisplayName("Olmayan emri iptal: CancelRejected, defter değişmez")
        void cancelUnknown() {
            limit(AYSE, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, 999));

            assertEquals(List.of(new CancelRejected(SYM, T, 999, RejectReason.UNKNOWN_ORDER)), events.all());
            assertEquals(1, book.orderCount());
        }

        @Test
        @DisplayName("Tamamen dolmuş emri iptal: CancelRejected")
        void cancelFilled() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(T, sell));

            assertEquals(List.of(new CancelRejected(SYM, T, sell, RejectReason.UNKNOWN_ORDER)), events.all());
        }

        @Test
        @DisplayName("Aynı emri iki kez iptal: ikincisi reddedilir")
        void doubleCancel() {
            long id = limit(AYSE, BUY, 100, 10);
            engine.cancel(new CancelCommand(T, id));
            events.clear();
            engine.cancel(new CancelCommand(T, id));

            assertEquals(List.of(new CancelRejected(SYM, T, id, RejectReason.UNKNOWN_ORDER)), events.all());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Self-trade önleme")
    class SelfTrade {

        @Test
        @DisplayName("Gelen emir aynı hesabın bekleyen emrine denk gelirse işlem olmaz, kalanı iptal edilir")
        void selfTradeOnFirstContact() {
            long sell = limit(AYSE, SELL, 100, 10);
            events.clear();
            long buy = limit(AYSE, BUY, 100, 5);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, AYSE, cid(buy), BUY, OrderType.LIMIT, 100, 5, 2),
                    new OrderCancelled(SYM, T, buy, 5, CancelReason.SELF_TRADE_PREVENTION)
            ), events.all());
            assertTrue(book.isEmpty(BUY), "Self-trade'e takılan LIMIT emrin kalanı deftere yazılmamalı");
            assertEquals(10, book.quantityAt(SELL, 100), "Bekleyen emre dokunulmamalı");
            assertEquals(sell, book.peekBest(SELL).orderId());
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("Süpürürken kendi emrine gelince durur: önceki işlemler geçerli, sadece kalan iptal")
        void selfTradeMidSweepKeepsEarlierTrades() {
            long other = limit(BURAK, SELL, 100, 4);
            long own = limit(AYSE, SELL, 100, 10);   // aynı seviyede, BURAK'ın arkasında
            long cheap = limit(CAN, SELL, 99, 3);
            events.clear();
            long buy = limit(AYSE, BUY, 101, 20);

            assertEquals(List.of(
                    new OrderAccepted(SYM, T, buy, AYSE, cid(buy), BUY, OrderType.LIMIT, 101, 20, 4),
                    new TradeExecuted(SYM, T, 1, cheap, buy, CAN, AYSE, BUY, 99, 3),
                    new TradeExecuted(SYM, T, 2, other, buy, BURAK, AYSE, BUY, 100, 4),
                    new OrderCancelled(SYM, T, buy, 13, CancelReason.SELF_TRADE_PREVENTION)
            ), events.all());
            assertTrue(book.isEmpty(BUY));
            assertEquals(own, book.peekBest(SELL).orderId());
            assertEquals(10, book.quantityAt(SELL, 100));
            BookInvariants.check(book);
        }

        @Test
        @DisplayName("MARKET emirde de geçerli; iptal sebebi NO_LIQUIDITY değil SELF_TRADE_PREVENTION")
        void selfTradeMarketOrder() {
            limit(AYSE, BUY, 100, 5);
            events.clear();
            long sell = market(AYSE, SELL, 5);

            assertTrue(trades().isEmpty());
            assertEquals(List.of(new OrderCancelled(SYM, T, sell, 5, CancelReason.SELF_TRADE_PREVENTION)),
                    events.ofType(OrderCancelled.class));
            assertEquals(5, book.quantityAt(BUY, 100));
            BookInvariants.check(book);
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Zaman ve sembol")
    class TimeAndSymbol {

        @Test
        @DisplayName("Her olay, onu doğuran komutun zamanını ve motorun sembolünü taşır")
        void eventsCarryCommandTimestamp() {
            long sell = engine.submit(NewOrderCommand.limit(1_000, AYSE, nextCid(), SELL, 100, 10));
            long buy = engine.submit(NewOrderCommand.limit(2_000, BURAK, nextCid(), BUY, 100, 4));
            engine.cancel(new CancelCommand(3_000, sell));

            assertEquals(List.of(
                    new OrderAccepted(SYM, 1_000, sell, AYSE, cid(sell), SELL, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, 1_000, sell, SELL, 100, 10),
                    new OrderAccepted(SYM, 2_000, buy, BURAK, cid(buy), BUY, OrderType.LIMIT, 100, 4, 2),
                    new TradeExecuted(SYM, 2_000, 1, sell, buy, AYSE, BURAK, BUY, 100, 4),
                    new OrderCancelled(SYM, 3_000, sell, 6, CancelReason.USER_REQUESTED)
            ), events.all());
        }

        @Test
        @DisplayName("Öncelik timestamp'e değil sequence'e göre: geç damgalı ama önce gelen emir önce eşleşir")
        void priorityIgnoresTimestamp() {
            long first = engine.submit(NewOrderCommand.limit(5_000, AYSE, nextCid(), SELL, 100, 10));
            engine.submit(NewOrderCommand.limit(1_000, BURAK, nextCid(), SELL, 100, 10));   // daha erken damga, ama sonra geldi
            limit(CAN, BUY, 100, 10);

            assertEquals(first, trades().get(0).makerOrderId());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("clientOrderId tekrar kontrolü (Karar 13)")
    class ClientOrderIds {

        @Test
        @DisplayName("Aynı hesap + aynı clientOrderId: ikincisi DUPLICATE ile reddedilir, deftere ve sıraya dokunmaz")
        void duplicateSameAccountRejected() {
            long first = limit(AYSE, "x-1", BUY, 100, 10);
            events.clear();
            long second = limit(AYSE, "x-1", BUY, 101, 5);

            assertEquals(List.of(new OrderRejected(SYM, T, second, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
            assertEquals(1, book.orderCount());
            assertEquals(first, book.peekBest(BUY).orderId());

            limit(BURAK, BUY, 99, 1);
            assertEquals(2, events.ofType(OrderAccepted.class).get(0).sequence(),
                    "Reddedilen kopya sequence tüketmemeli");
        }

        @Test
        @DisplayName("Farklı hesaplar aynı clientOrderId'yi kullanabilir")
        void differentAccountsMayShareId() {
            limit(AYSE, "x-1", BUY, 100, 10);
            limit(BURAK, "x-1", BUY, 100, 10);

            assertEquals(2, events.ofType(OrderAccepted.class).size());
            assertTrue(events.ofType(OrderRejected.class).isEmpty());
        }

        @Test
        @DisplayName("KRİTİK: ilk emir tamamen dolup defterden çıktıktan SONRA gelen kopya da reddedilir")
        void duplicateAfterFullyFilledRejected() {
            limit(AYSE, "x-1", SELL, 100, 10);
            limit(BURAK, BUY, 100, 10);   // AYSE'nin emri tamamen dolar, defter boşalır
            assertEquals(0, book.orderCount());
            events.clear();

            long copy = limit(AYSE, "x-1", SELL, 100, 10);   // yeniden gönderilen kopya

            assertEquals(List.of(new OrderRejected(SYM, T, copy, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
            assertEquals(0, book.orderCount(), "Kopya deftere yazılmamalı");
        }

        @Test
        @DisplayName("Kabul edilip hemen iptal edilen emir de id'sini harcar (MARKET, likidite yok)")
        void acceptedThenCancelledStillConsumesId() {
            market(AYSE, "m-1", BUY, 5);   // boş defter: kabul + NO_LIQUIDITY iptali
            events.clear();

            long copy = market(AYSE, "m-1", BUY, 5);

            assertEquals(List.of(new OrderRejected(SYM, T, copy, AYSE, "m-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)),
                    events.all());
        }

        @Test
        @DisplayName("Reddedilen (geçersiz) emir id'yi HARCAMAZ: düzeltilmiş emir aynı id ile kabul edilir, sonraki kopya reddedilir")
        void rejectedOrderDoesNotConsumeId() {
            long invalid = limit(AYSE, "x-1", BUY, 100, 0);    // miktar 0
            long fixed = limit(AYSE, "x-1", BUY, 100, 10);     // düzeltilmiş emir, aynı id
            long copy = limit(AYSE, "x-1", BUY, 100, 10);      // düzeltilmiş emrin kopyası

            assertEquals(List.of(
                    new OrderRejected(SYM, T, invalid, AYSE, "x-1", RejectReason.INVALID_QUANTITY),
                    new OrderAccepted(SYM, T, fixed, AYSE, "x-1", BUY, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(SYM, T, fixed, BUY, 100, 10),
                    new OrderRejected(SYM, T, copy, AYSE, "x-1", RejectReason.DUPLICATE_CLIENT_ORDER_ID)
            ), events.all());
        }

        @Test
        @DisplayName("Hem geçersiz hem kopya olan emir: önce geçerlilik kontrol edilir (INVALID_QUANTITY)")
        void validationBeforeDuplicateCheck() {
            limit(AYSE, "x-1", BUY, 100, 10);
            events.clear();
            long bad = limit(AYSE, "x-1", BUY, 100, 0);

            assertEquals(List.of(new OrderRejected(SYM, T, bad, AYSE, "x-1", RejectReason.INVALID_QUANTITY)),
                    events.all());
        }
    }

    // ------------------------------------------------------------------
    @Nested
    @DisplayName("Doğrulama")
    class Validation {

        @Test
        @DisplayName("Miktar 0 ya da negatifse reddedilir")
        void invalidQuantity() {
            long a = limit(AYSE, BUY, 100, 0);
            long b = market(AYSE, SELL, -5);

            assertEquals(List.of(
                    new OrderRejected(SYM, T, a, AYSE, cid(a), RejectReason.INVALID_QUANTITY),
                    new OrderRejected(SYM, T, b, AYSE, cid(b), RejectReason.INVALID_QUANTITY)
            ), events.all());
            assertEquals(0, book.orderCount());
        }

        @Test
        @DisplayName("LIMIT emirde fiyat 0 ya da negatifse reddedilir")
        void invalidPrice() {
            long a = limit(AYSE, BUY, 0, 10);
            long b = limit(AYSE, SELL, -1, 10);

            assertEquals(List.of(
                    new OrderRejected(SYM, T, a, AYSE, cid(a), RejectReason.INVALID_PRICE),
                    new OrderRejected(SYM, T, b, AYSE, cid(b), RejectReason.INVALID_PRICE)
            ), events.all());
        }

        @Test
        @DisplayName("Reddedilen emir eşleşmez ve defteri değiştirmez")
        void rejectedOrderDoesNotTouchBook() {
            limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 0);

            assertTrue(trades().isEmpty());
            assertEquals(10, book.quantityAt(SELL, 100));
        }
    }
}
