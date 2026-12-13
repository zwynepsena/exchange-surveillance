package com.exchange.engine.model;

/** The side of an order. */
public enum Side {
    BUY,
    SELL;

    /** The other side: SELL for BUY, BUY for SELL. Used to find the opposite book when matching. */
    public Side opposite() {
        return this == BUY ? SELL : BUY;
    }
}
