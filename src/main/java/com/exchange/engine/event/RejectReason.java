package com.exchange.engine.event;

public enum RejectReason {
    /** Quantity <= 0 */
    INVALID_QUANTITY,
    /** Price <= 0 on a LIMIT order */
    INVALID_PRICE,
    /**
     * This account already had an order ACCEPTED with this clientOrderId (for all time, even if that order has since
     * filled or been cancelled). The id of a rejected order is not used up and may be reused (PLAN.md, decision 13).
     */
    DUPLICATE_CLIENT_ORDER_ID,
    /** The order to be cancelled is not in the book */
    UNKNOWN_ORDER
}
