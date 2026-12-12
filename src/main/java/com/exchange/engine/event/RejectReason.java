package com.exchange.engine.event;

public enum RejectReason {
    /** Miktar <= 0 */
    INVALID_QUANTITY,
    /** LIMIT emirde fiyat <= 0 */
    INVALID_PRICE,
    /** İptal edilmek istenen emir defterde yok */
    UNKNOWN_ORDER
}
