package com.exchange.engine.model;

/**
 * LIMIT  : Trades at the given price or better. Any remainder rests in the book.
 * MARKET : Has no price; trades immediately at the best available prices.
 *          Any remainder does NOT rest; it is cancelled (CancelReason.NO_LIQUIDITY).
 */
public enum OrderType {
    LIMIT,
    MARKET
}
