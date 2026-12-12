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

    RecordingListener events;
    MatchingEngine engine;
    OrderBook book;

    @BeforeEach
    void setUp() {
        events = new RecordingListener();
        book = newBook();
        engine = new MatchingEngine(book, events);
    }

    long limit(long acc, com.exchange.engine.model.Side side, long price, long qty) {
        return engine.submit(NewOrderCommand.limit(acc, side, price, qty));
    }

    long market(long acc, com.exchange.engine.model.Side side, long qty) {
        return engine.submit(NewOrderCommand.market(acc, side, qty));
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
                    new OrderAccepted(id, AYSE, BUY, OrderType.LIMIT, 100, 10, 1),
                    new OrderRested(id, BUY, 100, 10)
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
                    new OrderAccepted(buy, BURAK, BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(1, sell, buy, AYSE, BURAK, BUY, 100, 10)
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
                    new OrderAccepted(buy, BURAK, BUY, OrderType.LIMIT, 100, 10, 2),
                    new TradeExecuted(1, sell, buy, AYSE, BURAK, BUY, 100, 4),
                    new OrderRested(buy, BUY, 100, 6)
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
                    new TradeExecuted(1, s100, buy, AYSE, BURAK, BUY, 100, 10),
                    new TradeExecuted(2, s101, buy, AYSE, BURAK, BUY, 101, 10)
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
                    new OrderAccepted(buy, BURAK, BUY, OrderType.MARKET, 0, 8, 3),
                    new TradeExecuted(1, s100, buy, AYSE, BURAK, BUY, 100, 5),
                    new TradeExecuted(2, s101, buy, AYSE, BURAK, BUY, 101, 3)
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
            assertEquals(List.of(new OrderCancelled(buy, 7, CancelReason.NO_LIQUIDITY)),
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
                    new OrderAccepted(buy, BURAK, BUY, OrderType.MARKET, 0, 10, 1),
                    new OrderCancelled(buy, 10, CancelReason.NO_LIQUIDITY)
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
            engine.cancel(new CancelCommand(id));

            assertEquals(List.of(new OrderCancelled(id, 10, CancelReason.USER_REQUESTED)), events.all());
            assertTrue(book.isEmpty(BUY));
            assertNull(book.get(id));
        }

        @Test
        @DisplayName("İptal edilen emirle artık eşleşme olmaz")
        void cancelledOrderDoesNotTrade() {
            long sell = limit(AYSE, SELL, 100, 10);
            engine.cancel(new CancelCommand(sell));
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
            engine.cancel(new CancelCommand(sell));

            assertEquals(List.of(new OrderCancelled(sell, 6, CancelReason.USER_REQUESTED)), events.all());
        }

        @Test
        @DisplayName("Olmayan emri iptal: CancelRejected, defter değişmez")
        void cancelUnknown() {
            limit(AYSE, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(999));

            assertEquals(List.of(new CancelRejected(999, RejectReason.UNKNOWN_ORDER)), events.all());
            assertEquals(1, book.orderCount());
        }

        @Test
        @DisplayName("Tamamen dolmuş emri iptal: CancelRejected")
        void cancelFilled() {
            long sell = limit(AYSE, SELL, 100, 10);
            limit(BURAK, BUY, 100, 10);
            events.clear();
            engine.cancel(new CancelCommand(sell));

            assertEquals(List.of(new CancelRejected(sell, RejectReason.UNKNOWN_ORDER)), events.all());
        }

        @Test
        @DisplayName("Aynı emri iki kez iptal: ikincisi reddedilir")
        void doubleCancel() {
            long id = limit(AYSE, BUY, 100, 10);
            engine.cancel(new CancelCommand(id));
            events.clear();
            engine.cancel(new CancelCommand(id));

            assertEquals(List.of(new CancelRejected(id, RejectReason.UNKNOWN_ORDER)), events.all());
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
                    new OrderRejected(a, AYSE, RejectReason.INVALID_QUANTITY),
                    new OrderRejected(b, AYSE, RejectReason.INVALID_QUANTITY)
            ), events.all());
            assertEquals(0, book.orderCount());
        }

        @Test
        @DisplayName("LIMIT emirde fiyat 0 ya da negatifse reddedilir")
        void invalidPrice() {
            long a = limit(AYSE, BUY, 0, 10);
            long b = limit(AYSE, SELL, -1, 10);

            assertEquals(List.of(
                    new OrderRejected(a, AYSE, RejectReason.INVALID_PRICE),
                    new OrderRejected(b, AYSE, RejectReason.INVALID_PRICE)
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
