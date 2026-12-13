package com.exchange.engine.command;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

import java.util.Objects;

/**
 * A "new order" request from outside. The engine assigns it an orderId and a sequence.
 * For MARKET orders the price is ignored (0 may be passed).
 *
 * timestamp: the command's time (epoch milliseconds), supplied from OUTSIDE. The engine never calls
 * System.currentTimeMillis(); otherwise a replay would produce different results. Priority at the same price
 * follows the sequence the engine assigns, not the timestamp.
 *
 * clientOrderId: the id chosen by the sender (PLAN.md, decision 13). The sender does not know the orderId the
 * engine will assign; it matches the result of its order (OrderAccepted / OrderRejected) by this field. An account
 * can get a given clientOrderId accepted only ONCE (for all time); a repeat is rejected with DUPLICATE_CLIENT_ORDER_ID.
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
