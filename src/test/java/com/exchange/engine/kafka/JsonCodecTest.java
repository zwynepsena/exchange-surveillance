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

/** JSON format (PLAN.md, decision 10). No Docker needed. */
class JsonCodecTest {

    private final JsonCodec codec = new JsonCodec();

    // ------------------------------------------------------------------ events

    @Test
    @DisplayName("Event JSON: v, type, symbol, timestamp first; order type as 'orderType'; numbers are integers")
    void encodesOrderAccepted() {
        String json = codec.encodeEvent(new OrderAccepted("BTC-TRY", 1_700_000_000_000L,
                7, 1, "k1", BUY, OrderType.LIMIT, 10_000_000, 5, 3));

        assertEquals("{\"v\":1,\"type\":\"OrderAccepted\",\"symbol\":\"BTC-TRY\",\"timestamp\":1700000000000,"
                + "\"orderId\":7,\"accountId\":1,\"clientOrderId\":\"k1\",\"side\":\"BUY\",\"orderType\":\"LIMIT\","
                + "\"price\":10000000,\"quantity\":5,\"sequence\":3}", json);
    }

    @Test
    @DisplayName("TradeExecuted JSON")
    void encodesTradeExecuted() {
        String json = codec.encodeEvent(new TradeExecuted("BTC-TRY", 5, 1, 10, 11, 1, 2, SELL, 10_000_000, 4));

        assertEquals("{\"v\":1,\"type\":\"TradeExecuted\",\"symbol\":\"BTC-TRY\",\"timestamp\":5,"
                + "\"tradeId\":1,\"makerOrderId\":10,\"takerOrderId\":11,\"makerAccountId\":1,\"takerAccountId\":2,"
                + "\"takerSide\":\"SELL\",\"price\":10000000,\"quantity\":4}", json);
    }

    @Test
    @DisplayName("Every event type carries its own name in the 'type' field")
    void everyEventHasTypeField() {
        assertTrue(codec.encodeEvent(new OrderRejected("S", 1, 1, 1, "k1", RejectReason.INVALID_PRICE))
                .contains("\"type\":\"OrderRejected\""));
        assertTrue(codec.encodeEvent(new OrderRested("S", 1, 1, BUY, 100, 5))
                .contains("\"type\":\"OrderRested\""));
        assertTrue(codec.encodeEvent(new OrderCancelled("S", 1, 1, 5, CancelReason.SELF_TRADE_PREVENTION))
                .contains("\"reason\":\"SELF_TRADE_PREVENTION\""));
        assertTrue(codec.encodeEvent(new CancelRejected("S", 1, 1, RejectReason.UNKNOWN_ORDER))
                .contains("\"type\":\"CancelRejected\""));
    }

    // ------------------------------------------------------------------ commands

    @Test
    @DisplayName("A NewOrder command is decoded")
    void decodesNewOrder() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"BTC-TRY\","
                + "\"timestamp\":1700000000000,\"accountId\":1,\"clientOrderId\":\"k1\",\"side\":\"BUY\",\"orderType\":\"LIMIT\","
                + "\"price\":10000000,\"quantity\":5}");

        assertEquals("BTC-TRY", in.symbol());
        assertEquals(NewOrderCommand.limit(1_700_000_000_000L, 1, "k1", BUY, 10_000_000, 5), in.command());
    }

    @Test
    @DisplayName("A MARKET order may omit price, which is treated as 0")
    void marketWithoutPrice() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,"
                + "\"accountId\":1,\"clientOrderId\":\"k1\",\"side\":\"SELL\",\"orderType\":\"MARKET\",\"quantity\":5}");

        assertEquals(NewOrderCommand.market(1, 1, "k1", SELL, 5), in.command());
    }

    @Test
    @DisplayName("A Cancel command is decoded")
    void decodesCancel() {
        InboundCommand in = codec.decodeCommand(
                "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":9,\"orderId\":42}");

        assertEquals(new CancelCommand(9, 42), in.command());
    }

    @Test
    @DisplayName("encodeCommand → decodeCommand returns the same command")
    void commandRoundTrip() {
        var order = NewOrderCommand.limit(123, 7, "sim-42", SELL, 10_000_001, 3);
        var cancel = new CancelCommand(456, 9);

        assertEquals(new InboundCommand("BTC-TRY", order), codec.decodeCommand(codec.encodeCommand("BTC-TRY", order)));
        assertEquals(new InboundCommand("BTC-TRY", cancel), codec.decodeCommand(codec.encodeCommand("BTC-TRY", cancel)));
    }

    @Test
    @DisplayName("Unknown extra fields are ignored (forward compatibility)")
    void ignoresUnknownFields() {
        InboundCommand in = codec.decodeCommand(
                "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":9,\"orderId\":42,\"traceId\":\"abc\"}");

        assertEquals(new CancelCommand(9, 42), in.command());
    }

    // ------------------------------------------------------------------ rejected

    @ParameterizedTest(name = "price = {0}")
    @ValueSource(strings = {"10000000.0", "1.5", "\"10000000\"", "1e7", "99999999999999999999"})
    @DisplayName("CRITICAL: a non-integer price is rejected (otherwise the long decision would be pointless)")
    void rejectsNonIntegerPrice(String price) {
        String json = "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,\"clientOrderId\":\"k1\","
                + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":" + price + ",\"quantity\":5}";

        CommandFormatException e = assertThrows(CommandFormatException.class, () -> codec.decodeCommand(json));
        assertTrue(e.getMessage().contains("price"), e.getMessage());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "bozuk json",
            "[1,2,3]",
            "{\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",                    // v missing
            "{\"v\":2,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",            // wrong v
            "{\"v\":1,\"type\":\"Modify\",\"symbol\":\"S\",\"timestamp\":1,\"orderId\":1}",            // unknown type
            "{\"v\":1,\"type\":\"Cancel\",\"timestamp\":1,\"orderId\":1}",                             // symbol missing
            "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"orderId\":1}",                            // timestamp missing
            "{\"v\":1,\"type\":\"Cancel\",\"symbol\":\"S\",\"timestamp\":1}",                          // orderId missing
            "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,\"clientOrderId\":\"k1\","
                    + "\"side\":\"buy\",\"orderType\":\"LIMIT\",\"price\":1,\"quantity\":1}",          // side in lower case
            "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,\"clientOrderId\":\"k1\","
                    + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"quantity\":1}",                      // LIMIT without price
    })
    @DisplayName("Malformed commands are rejected")
    void rejectsMalformed(String json) {
        assertThrows(CommandFormatException.class, () -> codec.decodeCommand(json));
    }

    @ParameterizedTest(name = "clientOrderId = {0}")
    @ValueSource(strings = {"<missing>", "\"\"", "\"   \"", "42", "null"})
    @DisplayName("clientOrderId is required: rejected if missing, blank, a number or null")
    void rejectsMissingOrInvalidClientOrderId(String value) {
        String cid = value.equals("<missing>") ? "" : "\"clientOrderId\":" + value + ",";
        String json = "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1," + cid
                + "\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":5}";

        CommandFormatException e = assertThrows(CommandFormatException.class, () -> codec.decodeCommand(json));
        assertTrue(e.getMessage().contains("clientOrderId"), e.getMessage());
    }

    @Test
    @DisplayName("clientOrderId has at most 64 characters")
    void clientOrderIdLengthLimit() {
        String ok = "a".repeat(JsonCodec.MAX_CLIENT_ORDER_ID_LENGTH);
        String tooLong = ok + "a";
        String template = "{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,\"accountId\":1,"
                + "\"clientOrderId\":\"%s\",\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":5}";

        assertEquals(ok, ((NewOrderCommand) codec.decodeCommand(template.formatted(ok)).command()).clientOrderId());
        assertThrows(CommandFormatException.class, () -> codec.decodeCommand(template.formatted(tooLong)));
    }

    @Test
    @DisplayName("OrderRejected JSON carries clientOrderId (Python matches each order's result by it)")
    void rejectedEventCarriesClientOrderId() {
        String json = codec.encodeEvent(new OrderRejected("BTC-TRY", 5, 9, 3, "sim-42", RejectReason.DUPLICATE_CLIENT_ORDER_ID));

        assertEquals("{\"v\":1,\"type\":\"OrderRejected\",\"symbol\":\"BTC-TRY\",\"timestamp\":5,"
                + "\"orderId\":9,\"accountId\":3,\"clientOrderId\":\"sim-42\",\"reason\":\"DUPLICATE_CLIENT_ORDER_ID\"}", json);
    }

    @Test
    @DisplayName("Business-rule violations (such as quantity 0) are rejected by the engine, NOT the codec")
    void businessRulesAreEnginesJob() {
        InboundCommand in = codec.decodeCommand("{\"v\":1,\"type\":\"NewOrder\",\"symbol\":\"S\",\"timestamp\":1,"
                + "\"accountId\":1,\"clientOrderId\":\"k1\",\"side\":\"BUY\",\"orderType\":\"LIMIT\",\"price\":100,\"quantity\":0}");

        assertEquals(0, ((NewOrderCommand) in.command()).quantity());
    }
}
