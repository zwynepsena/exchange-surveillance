package com.exchange.engine.event;

import com.exchange.engine.model.Side;

/** The unmatched remainder of a LIMIT order was added to the book. */
public record OrderRested(String symbol, long timestamp,
                            long orderId, Side side, long price, long remainingQuantity) implements EngineEvent {
}
