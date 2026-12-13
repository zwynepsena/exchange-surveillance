package com.exchange.engine.event;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/**
 * The order passed validation and was accepted. This is the FIRST event for every accepted order.
 * At most ONE OrderAccepted is produced for a given (accountId, clientOrderId) (PLAN.md, decision 13).
 */
public record OrderAccepted(String symbol, long timestamp,
                            long orderId, long accountId, String clientOrderId,
                            Side side, OrderType type,
                            long price, long quantity, long sequence) implements EngineEvent {
}
