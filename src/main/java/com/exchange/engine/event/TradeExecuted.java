package com.exchange.engine.event;

import com.exchange.engine.model.Side;

/**
 * A match (trade).
 *   maker : the order resting in the book
 *   taker : the incoming order that "takes" the resting one
 * The price is ALWAYS the maker's price.
 */
public record TradeExecuted(String symbol, long timestamp,
                            long tradeId,
                            long makerOrderId, long takerOrderId,
                            long makerAccountId, long takerAccountId,
                            Side takerSide,
                            long price, long quantity) implements EngineEvent {
}
