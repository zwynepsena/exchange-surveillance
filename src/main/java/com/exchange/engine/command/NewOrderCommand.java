package com.exchange.engine.command;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/**
 * Dışarıdan gelen "yeni emir" isteği. Motor buna orderId ve sequence atar.
 * MARKET emirlerde price görmezden gelinir (0 verilebilir).
 *
 * timestamp: komutun zamanı (epoch milisaniye), DIŞARIDAN gelir. Motor System.currentTimeMillis() okumaz,
 * yoksa replay farklı sonuç üretir. Aynı fiyatta öncelik timestamp'e değil motorun verdiği sequence'e göredir.
 */
public record NewOrderCommand(long timestamp, long accountId, Side side, OrderType type, long price, long quantity) implements EngineCommand {

    public static NewOrderCommand limit(long timestamp, long accountId, Side side, long price, long quantity) {
        return new NewOrderCommand(timestamp, accountId, side, OrderType.LIMIT, price, quantity);
    }

    public static NewOrderCommand market(long timestamp, long accountId, Side side, long quantity) {
        return new NewOrderCommand(timestamp, accountId, side, OrderType.MARKET, 0L, quantity);
    }
}
