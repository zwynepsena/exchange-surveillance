package com.exchange.engine.kafka;

import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.OrderType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/** JSON formatı (PLAN, Karar 10). Docker gerekmez. */
class JsonCodecTest {

    private final JsonCodec codec = new JsonCodec();

    // ------------------------------------------------------------------ olaylar

    @Test
    @DisplayName("Olay JSON'u: v, type, symbol, timestamp başta; emir türü 'orderType'; sayılar tam sayı")
    void encodesOrderAccepted() {
        String json = codec.encodeEvent(new OrderAccepted("BTC-TRY", 1_700_000_000_000L,
                7, 1, BUY, OrderType.LIMIT, 10_000_000, 5, 3));

        assertEquals("{\"v\":1,\"type\":\"OrderAccepted\",\"symbol\":\"BTC-TRY\",\"timestamp\":1700000000000,"
                + "\"orderId\":7,\"accountId\":1,\"side\":\"BUY\",\"orderType\":\"LIMIT\","
                + "\"price\":10000000,\"quantity\":5,\"sequence\":3}", json);
    }

    @Test
    @DisplayName("TradeExecuted JSON'u")
    void encodesTradeExecuted() {
        String json = codec.encodeEvent(new TradeExecuted("BTC-TRY", 5, 1, 10, 11, 1, 2, SELL, 10_000_000, 4));

        assertEquals("{\"v\":1,\"type\":\"TradeExecuted\",\"symbol\":\"BTC-TRY\",\"timestamp\":5,"
                + "\"tradeId\":1,\"makerOrderId\":10,\"takerOrderId\":11,\"makerAccountId\":1,\"takerAccountId\":2,"
                + "\"takerSide\":\"SELL\",\"price\":10000000,\"quantity\":4}", json);
    }

    @Test
    @DisplayName("Her olay türü kendi adıyla 'type' alanı taşır")
    void everyEventHasTypeField() {
        assertTrue(codec.encodeEvent(new OrderRejected("S", 1, 1, 1, RejectReason.INVALID_PRICE))
                .contains("\"type\":\"OrderRejected\""));
        assertTrue(codec.encodeEvent(new OrderRested("S", 1, 1, BUY, 100, 5))
                .contains("\"type\":\"OrderRested\""));
        assertTrue(codec.encodeEvent(new OrderCancelled("S", 1, 1, 5, CancelReason.SELF_TRADE_PREVENTION))
                .contains("\"reason\":\"SELF_TRADE_PREVENTION\""));
        assertTrue(codec.encodeEvent(new CancelRejected("S", 1, 1, RejectReason.UNKNOWN_ORDER))
                .contains("\"type\":\"CancelRejected\""));
    }

    // ------------------------------------------------------------------ komutlar

    @Test
    @DisplayName("NewOrder komutu okunur")
    void decodesNewOrder() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"BTC-TRY\","
                + "\"timestamp\":1700000000000,\"accountId\":1,\"side\":\"BUY\",\"orderType\":\"LIMIT\","
                + "\"price\":10000000,\"quantity\":5}");

        assertEquals("BTC-TRY", in.symbol());
        assertEquals(NewOrderCommand.limit(1_700_000_000_000L, 1, BUY, 10_000_000, 5), in.command());
    }

    @Test
    @DisplayName("MARKET emirde price yazılmayabilir, 0 sayılır")
    void marketWithoutPrice() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,"
                + "\"accountId\":1,\"side\":\"SELL\",\"orderType\":\"MARKET\",\"quantity\":5}");

        assertEquals(NewOrderCommand.market(1, 1, SELL, 5), in.command());
    }

    @Test
    @DisplayName("Cancel komutu okunur")
    void decodesCancel() {
        InboundCommand in = codec.decodeCommand(
                "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":9,\"orderId\":42}");

        assertEquals(new CancelCommand(9, 42), in.command());
    }

    @Test
    @DisplayName("encodeCommand → decodeCommand aynı komutu verir")
    void commandRoundTrip() {
        var order = NewOrderCommand.limit(123, 7, SELL, 10_000_001, 3);
        var cancel = new CancelCommand(456, 9);

        assertEquals(new InboundCommand("BTC-TRY", order), codec.decodeCommand(codec.encodeCommand("BTC-TRY", order)));
        assertEquals(new InboundCommand("BTC-TRY", cancel), codec.decodeCommand(codec.encodeCommand("BTC-TRY", cancel)));
    }

    @Test
    @DisplayName("Bilinmeyen ek alanlar yok sayılır (ileriye uyumluluk)")
    void ignoresUnknownFields() {
        InboundCommand in = codec.decodeCommand(
                "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":9,\"orderId\":42,\"traceId\":\"abc\"}");

        assertEquals(new CancelCommand(9, 42), in.command());
    }

    // ------------------------------------------------------------------ reddedilenler

    @ParameterizedTest(name = "price = {0}")
    @ValueSource(strings = {"10000000.0", "1.5", "\"10000000\"", "1e7", "99999999999999999999"})
    @DisplayName("KRİTİK: fiyat tam sayı değilse reddedilir (long kararının anlamı kalmaz)")
    void rejectsNonIntegerPrice(String price) {
        String json = "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,"
                + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":" + price + ",\"quantity\":5}";

        CommandFormatException e = assertThrows(CommandFormatException.class, () -> codec.decodeCommand(json));
        assertTrue(e.getMessage().contains("price"), e.getMessage());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "bozuk json",
            "[1,2,3]",
            "{\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",                    // v yok
            "{\"v\":2,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",            // v yanlış
            "{\"v\":1,\"type\":\"Modify\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",            // tür bilinmiyor
            "{\"v\":1,\"type\":\"Cancel\",\"timestamp\":1,\"orderId\":1}",                             // symbol yok
            "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"orderId\":1}",                            // timestamp yok
            "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1}",                          // orderId yok
            "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,"
                    + "\"side\":\"buy\",\"orderType\":\"LIMIT\",\"price\":1,\"quantity\":1}",          // side küçük harf
            "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,"
                    + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"quantity\":1}",                      // LIMIT'te price yok
    })
    @DisplayName("Biçime uymayan komutlar reddedilir")
    void rejectsMalformed(String json) {
        assertThrows(CommandFormatException.class, () -> codec.decodeCommand(json));
    }

    @Test
    @DisplayName("İş kuralı ihlalleri (miktar 0 gibi) codec'te DEĞİL motorda reddedilir")
    void businessRulesAreEnginesJob() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,"
                + "\"accountId\":1,\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":0}");

        assertEquals(0, ((NewOrderCommand) in.command()).quantity());
    }
}
