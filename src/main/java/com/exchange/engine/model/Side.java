package com.exchange.engine.model;

/** Emrin yönü. */
public enum Side {
    BUY,
    SELL;

    /** Karşı taraf: BUY için SELL, SELL için BUY. Eşleştirmede karşı defteri bulmak için. */
    public Side opposite() {
        return this == BUY ? SELL : BUY;
    }
}
