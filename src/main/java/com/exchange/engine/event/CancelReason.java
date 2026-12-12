package com.exchange.engine.event;

public enum CancelReason {
    /** Kullanıcı CancelCommand gönderdi */
    USER_REQUESTED,
    /** MARKET emrin karşılığı defterde kalmadı, kalan kısım iptal edildi */
    NO_LIQUIDITY
}
