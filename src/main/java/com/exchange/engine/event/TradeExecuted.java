package com.exchange.engine.event;

import com.exchange.engine.model.Side;

/**
 * Bir eşleşme (işlem).
 *   maker : defterde bekleyen emir
 *   taker : yeni gelip defterdeki emri "alan" emir
 * price HER ZAMAN maker'ın fiyatıdır.
 */
public record TradeExecuted(String symbol, long timestamp,
                            long tradeId,
                            long makerOrderId, long takerOrderId,
                            long makerAccountId, long takerAccountId,
                            Side takerSide,
                            long price, long quantity) implements EngineEvent {
}
