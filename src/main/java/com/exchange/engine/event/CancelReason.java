package com.exchange.engine.event;

public enum CancelReason {
    /** The user sent a CancelCommand */
    USER_REQUESTED,
    /** Nothing left in the book to fill a MARKET order; the remainder was cancelled */
    NO_LIQUIDITY,
    /**
     * The incoming order would have matched a resting order of the same account (self-trade).
     * Trades made up to that point stand; the REMAINDER of the incoming order is cancelled and never rests.
     * The resting order is left untouched.
     */
    SELF_TRADE_PREVENTION
}
