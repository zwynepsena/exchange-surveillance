package com.exchange.engine.event;

import com.exchange.engine.model.Side;

/** LIMIT emrin eşleşmeyen kalanı deftere yazıldı. */
public record OrderRested(String symbol, long timestamp,
                            long orderId, Side side, long price, long remainingQuantity) implements EngineEvent {
}
