package com.exchange.engine.event;

import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

/**
 * Emir doğrulamadan geçti ve motora kabul edildi. Her kabul edilen emir için İLK olay budur.
 * Aynı (accountId, clientOrderId) için en fazla BİR OrderAccepted üretilir (PLAN, Karar 13).
 */
public record OrderAccepted(String symbol, long timestamp,
                            long orderId, long accountId, String clientOrderId,
                            Side side, OrderType type,
                            long price, long quantity, long sequence) implements EngineEvent {
}
