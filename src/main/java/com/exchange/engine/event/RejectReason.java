package com.exchange.engine.event;

public enum RejectReason {
    /** Miktar <= 0 */
    INVALID_QUANTITY,
    /** LIMIT emirde fiyat <= 0 */
    INVALID_PRICE,
    /**
     * Bu hesap bu clientOrderId ile daha önce KABUL EDİLMİŞ bir emir gönderdi (tüm zamanlar; emir dolmuş,
     * iptal edilmiş olsa da). Reddedilmiş bir emrin id'si harcanmaz, tekrar kullanılabilir (PLAN, Karar 13).
     */
    DUPLICATE_CLIENT_ORDER_ID,
    /** İptal edilmek istenen emir defterde yok */
    UNKNOWN_ORDER
}
