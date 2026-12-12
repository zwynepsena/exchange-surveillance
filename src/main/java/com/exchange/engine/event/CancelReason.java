package com.exchange.engine.event;

public enum CancelReason {
    /** Kullanıcı CancelCommand gönderdi */
    USER_REQUESTED,
    /** MARKET emrin karşılığı defterde kalmadı, kalan kısım iptal edildi */
    NO_LIQUIDITY,
    /**
     * Gelen emir, aynı hesabın defterde bekleyen emriyle eşleşecekti (self-trade).
     * O ana kadar yapılan işlemler geçerli kalır; gelen emrin KALANI iptal edilir, deftere yazılmaz.
     * Bekleyen emre dokunulmaz.
     */
    SELF_TRADE_PREVENTION
}
