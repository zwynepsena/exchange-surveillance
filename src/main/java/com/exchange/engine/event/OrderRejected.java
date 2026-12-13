package com.exchange.engine.event;

/** The order failed validation. No other event is produced for it and the book is not touched. */
public record OrderRejected(String symbol, long timestamp,
                            long orderId, long accountId, String clientOrderId,
                            RejectReason reason) implements EngineEvent {
}
