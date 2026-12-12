package com.exchange.engine.event;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/** Emir doğrulamadan geçti ve motora kabul edildi. Her kabul edilen emir için İLK olay budur. */
public record OrderAccepted(String symbol, long timestamp,
                            long orderId, long accountId, Side side, OrderType type,
                            long price, long quantity, long sequence) implements EngineEvent {
}
