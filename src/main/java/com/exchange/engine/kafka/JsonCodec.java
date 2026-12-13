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
 * Komutları ve olayları JSON'a çevirir / JSON'dan okur. PLAN, Karar 10'u uygular:
 *   1. Fiyat ve miktar her zaman JSON tam sayısıdır. 100.0, 1.5 ve "100" REDDEDİLİR
 *      (Jackson varsayılan olarak 1.5'i sessizce 1 yapar; bu sınıf o yolu kullanmaz).
 *   2. Her mesajda "type" alanı var: komutlarda "NewOrder" / "Cancel", olaylarda record adı ("TradeExecuted").
 *   3. Her mesajda "v": 1 var. Başka sürümdeki mesaj reddedilir.
 *   4. Her mesajda "symbol" var; Kafka key'i de aynı semboldür.
 * Emir türü (LIMIT/MARKET), "type" ile çakışmasın diye "orderType" adıyla yazılır.
 *
 * Komut örnekleri:
 *   {"v":1,"type":"NewOrder","symbol":"BTC-TRY","timestamp":1700000000000,
 *    "accountId":1,"clientOrderId":"sim-42","side":"BUY","orderType":"LIMIT","price":10000000,"quantity":5}
 *   {"v":1,"type":"Cancel","symbol":"BTC-TRY","timestamp":1700000000500,"orderId":1}
 * MARKET emirde "price" yazılmayabilir (0 sayılır).
 * "clientOrderId" zorunlu: boş olmayan, en fazla MAX_CLIENT_ORDER_ID_LENGTH karakterlik metin (PLAN, Karar 13).
 * OrderAccepted ve OrderRejected olayları da "clientOrderId" taşır.
 *
 * Bu sınıf yalnızca BİÇİMİ kontrol eder. İş kuralları (ör. miktar <= 0) motorda kalır;
 * motor onlara OrderRejected ile cevap verir.
 */
public final class JsonCodec {

    public static final int VERSION = 1;

    /** Motor kabul edilen id'leri tüm zamanlar için bellekte tutar; bu yüzden uzunluk sınırlı. */
    public static final int MAX_CLIENT_ORDER_ID_LENGTH = 64;

    private final ObjectMapper mapper = new ObjectMapper();

    // ------------------------------------------------------------------ komutlar

    public InboundCommand decodeCommand(String json) {
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new CommandFormatException("Geçersiz JSON: " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new CommandFormatException("Mesaj bir JSON nesnesi olmalı");
        }
        long v = requireLong(root, "v");
        if (v != VERSION) {
            throw new CommandFormatException("Desteklenmeyen sürüm: v=" + v);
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
            default -> throw new CommandFormatException("Bilinmeyen komut türü: " + type);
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

    // ------------------------------------------------------------------ olaylar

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

    // ------------------------------------------------------------------ yardımcılar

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
            throw new CommandFormatException("Eksik alan: " + field);
        }
        return node;
    }

    /** Yalnızca long'a sığan JSON tam sayısını kabul eder. 100.0 / 1.5 / "100" reddedilir. */
    private static long requireLong(JsonNode root, String field) {
        JsonNode node = require(root, field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new CommandFormatException("'" + field + "' tam sayı olmalı, gelen: " + node);
        }
        return node.longValue();
    }

    private static String requireText(JsonNode root, String field) {
        JsonNode node = require(root, field);
        if (!node.isTextual() || node.textValue().isBlank()) {
            throw new CommandFormatException("'" + field + "' boş olmayan bir metin olmalı, gelen: " + node);
        }
        return node.textValue();
    }

    private static String requireClientOrderId(JsonNode root) {
        String id = requireText(root, "clientOrderId");
        if (id.length() > MAX_CLIENT_ORDER_ID_LENGTH) {
            throw new CommandFormatException("'clientOrderId' en fazla " + MAX_CLIENT_ORDER_ID_LENGTH
                    + " karakter olabilir, gelen: " + id.length());
        }
        return id;
    }

    private static <E extends Enum<E>> E requireEnum(JsonNode root, String field, Class<E> type) {
        String text = requireText(root, field);
        try {
            return Enum.valueOf(type, text);
        } catch (IllegalArgumentException e) {
            throw new CommandFormatException("Geçersiz '" + field + "' değeri: " + text);
        }
    }
}
