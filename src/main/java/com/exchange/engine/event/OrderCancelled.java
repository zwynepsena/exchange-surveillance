package com.exchange.engine.event;

/** The remaining part of an order was cancelled. cancelledQuantity = the quantity remaining at that moment. */
public record OrderCancelled(String symbol, long timestamp,
                            long orderId, long cancelledQuantity, CancelReason reason) implements EngineEvent {
}
