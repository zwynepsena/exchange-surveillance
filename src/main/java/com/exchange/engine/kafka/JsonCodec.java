package com.exchange.engine.kafka;

import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Converts commands and events to and from JSON. Implements PLAN.md, decision 10:
 *   1. Price and quantity are always JSON integers. 100.0, 1.5 and "100" are REJECTED
 *      (by default Jackson silently turns 1.5 into 1; this class does not use that path).
 *   2. Every message has a "type" field: "NewOrder" / "Cancel" for commands, the record name for events ("TradeExecuted").
 *   3. Every message has "v": 1. A message with any other version is rejected.
 *   4. Every message has "symbol"; the Kafka key is the same symbol.
 * The order type (LIMIT/MARKET) is written as "orderType" so it does not clash with "type".
 *
 * Command examples:
 *   {"v":1,"type":"NewOrder","symbol":"BTC-TRY","timestamp":1700000000000,
 *    "accountId":1,"clientOrderId":"sim-42","side":"BUY","orderType":"LIMIT","price":10000000,"quantity":5}
 *   {"v":1,"type":"Cancel","symbol":"BTC-TRY","timestamp":1700000000500,"orderId":1}
 * A MARKET order may omit "price" (treated as 0).
 * "clientOrderId" is required: non-blank text of at most MAX_CLIENT_ORDER_ID_LENGTH characters (PLAN.md, decision 13).
 * OrderAccepted and OrderRejected events carry "clientOrderId" too.
 *
 * This class checks FORMAT only. Business rules (e.g. quantity <= 0) stay in the engine,
 * which answers them with OrderRejected.
 */
public final class JsonCodec {

    public static final int VERSION = 1;

    /** The engine keeps accepted ids in memory for all time, so their length is limited. */
    public static final int MAX_CLIENT_ORDER_ID_LENGTH = 64;

    private final ObjectMapper mapper = new ObjectMapper();

    // ------------------------------------------------------------------ commands

    public InboundCommand decodeCommand(String json) {
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new CommandFormatException("Invalid JSON: " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new CommandFormatException("The message must be a JSON object");
        }
        long v = requireLong(root, "v");
        if (v != VERSION) {
            throw new CommandFormatException("Unsupported version: v=" + v);
        }
        String symbol = requireText(root, "symbol");
        String type = requireText(root, "type");
        long timestamp = requireLong(root, "timestamp");

        EngineCommand command = switch (type) {
            case "NewOrder" -> {
                OrderType orderType = requireEnum(root, "orderType", OrderType.class);
                long price = orderType == OrderType.MARKET && !root.has("price") ? 0L : requireLong(root, "price");
                yield new NewOrderCommand(timestamp,
                        requireLong(root, "accountId"),
                        requireClientOrderId(root),
                        requireEnum(root, "side", Side.class),
                        orderType,
                        price,
                        requireLong(root, "quantity"));
            }
            case "Cancel" -> new CancelCommand(timestamp, requireLong(root, "orderId"));
            default -> throw new CommandFormatException("Unknown command type: " + type);
        };
        return new InboundCommand(symbol, command);
    }

    public String encodeCommand(String symbol, EngineCommand command) {
        ObjectNode n = header(switch (command) {
            case NewOrderCommand c -> "NewOrder";
            case CancelCommand c -> "Cancel";
        }, symbol, command.timestamp());
        switch (command) {
            case NewOrderCommand c -> {
                n.put("accountId", c.accountId());
                n.put("clientOrderId", c.clientOrderId());
                n.put("side", c.side().name());
                n.put("orderType", c.type().name());
                n.put("price", c.price());
                n.put("quantity", c.quantity());
            }
            case CancelCommand c -> n.put("orderId", c.orderId());
        }
        return n.toString();
    }

    // ------------------------------------------------------------------ events

    public String encodeEvent(EngineEvent event) {
        ObjectNode n = header(event.getClass().getSimpleName(), event.symbol(), event.timestamp());
        switch (event) {
            case OrderAccepted e -> {
                n.put("orderId", e.orderId());
                n.put("accountId", e.accountId());
                n.put("clientOrderId", e.clientOrderId());
                n.put("side", e.side().name());
                n.put("orderType", e.type().name());
                n.put("price", e.price());
                n.put("quantity", e.quantity());
                n.put("sequence", e.sequence());
            }
            case OrderRejected e -> {
                n.put("orderId", e.orderId());
                n.put("accountId", e.accountId());
                n.put("clientOrderId", e.clientOrderId());
                n.put("reason", e.reason().name());
            }
            case TradeExecuted e -> {
                n.put("tradeId", e.tradeId());
                n.put("makerOrderId", e.makerOrderId());
                n.put("takerOrderId", e.takerOrderId());
                n.put("makerAccountId", e.makerAccountId());
                n.put("takerAccountId", e.takerAccountId());
                n.put("takerSide", e.takerSide().name());
                n.put("price", e.price());
                n.put("quantity", e.quantity());
            }
            case OrderRested e -> {
                n.put("orderId", e.orderId());
                n.put("side", e.side().name());
                n.put("price", e.price());
                n.put("remainingQuantity", e.remainingQuantity());
            }
            case OrderCancelled e -> {
                n.put("orderId", e.orderId());
                n.put("cancelledQuantity", e.cancelledQuantity());
                n.put("reason", e.reason().name());
            }
            case CancelRejected e -> {
                n.put("orderId", e.orderId());
                n.put("reason", e.reason().name());
            }
        }
        return n.toString();
    }

    // ------------------------------------------------------------------ helpers

    private ObjectNode header(String type, String symbol, long timestamp) {
        ObjectNode n = mapper.createObjectNode();
        n.put("v", VERSION);
        n.put("type", type);
        n.put("symbol", symbol);
        n.put("timestamp", timestamp);
        return n;
    }

    private static JsonNode require(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            throw new CommandFormatException("Missing field: " + field);
        }
        return node;
    }

    /** Accepts only a JSON integer that fits in a long. 100.0 / 1.5 / "100" are rejected. */
    private static long requireLong(JsonNode root, String field) {
        JsonNode node = require(root, field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new CommandFormatException("'" + field + "' must be an integer, got: " + node);
        }
        return node.longValue();
    }

    private static String requireText(JsonNode root, String field) {
        JsonNode node = require(root, field);
        if (!node.isTextual() || node.textValue().isBlank()) {
            throw new CommandFormatException("'" + field + "' must be non-blank text, got: " + node);
        }
        return node.textValue();
    }

    private static String requireClientOrderId(JsonNode root) {
        String id = requireText(root, "clientOrderId");
        if (id.length() > MAX_CLIENT_ORDER_ID_LENGTH) {
            throw new CommandFormatException("'clientOrderId' may have at most " + MAX_CLIENT_ORDER_ID_LENGTH
                    + " characters, got: " + id.length());
        }
        return id;
    }

    private static <E extends Enum<E>> E requireEnum(JsonNode root, String field, Class<E> type) {
        String text = requireText(root, field);
        try {
            return Enum.valueOf(type, text);
        } catch (IllegalArgumentException e) {
            throw new CommandFormatException("Invalid '" + field + "' value: " + text);
        }
    }
}
