package com.exchange.engine.command;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

import java.util.Objects;

/**
 * Dışarıdan gelen "yeni emir" isteği. Motor buna orderId ve sequence atar.
 * MARKET emirlerde price görmezden gelinir (0 verilebilir).
 *
 * timestamp: komutun zamanı (epoch milisaniye), DIŞARIDAN gelir. Motor System.currentTimeMillis() okumaz,
 * yoksa replay farklı sonuç üretir. Aynı fiyatta öncelik timestamp'e değil motorun verdiği sequence'e göredir.
 *
 * clientOrderId: emri gönderenin verdiği kimlik (PLAN, Karar 13). Gönderen, motorun vereceği orderId'yi
 * bilmez; emrinin sonucunu (OrderAccepted / OrderRejected) bu alanla eşleştirir. Aynı hesap aynı
 * clientOrderId'yi yalnızca BİR KEZ kabul ettirebilir (tüm zamanlar); tekrarı DUPLICATE_CLIENT_ORDER_ID ile reddedilir.
 */
public record NewOrderCommand(long timestamp, long accountId, String clientOrderId,
                              Side side, OrderType type, long price, long quantity) implements EngineCommand {

    public NewOrderCommand {
        Objects.requireNonNull(clientOrderId, "clientOrderId");
    }

    public static NewOrderCommand limit(long timestamp, long accountId, String clientOrderId,
                                        Side side, long price, long quantity) {
        return new NewOrderCommand(timestamp, accountId, clientOrderId, side, OrderType.LIMIT, price, quantity);
    }

    public static NewOrderCommand market(long timestamp, long accountId, String clientOrderId,
                                         Side side, long quantity) {
        return new NewOrderCommand(timestamp, accountId, clientOrderId, side, OrderType.MARKET, 0L, quantity);
    }
}
