package com.exchange.engine.command;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/**
 * Dışarıdan gelen "yeni emir" isteği. Motor buna orderId ve sequence atar.
 * MARKET emirlerde price görmezden gelinir (0 verilebilir).
 */
public record NewOrderCommand(long accountId, Side side, OrderType type, long price, long quantity) {

    public static NewOrderCommand limit(long accountId, Side side, long price, long quantity) {
        return new NewOrderCommand(accountId, side, OrderType.LIMIT, price, quantity);
    }

    public static NewOrderCommand market(long accountId, Side side, long quantity) {
        return new NewOrderCommand(accountId, side, OrderType.MARKET, 0L, quantity);
    }
}
