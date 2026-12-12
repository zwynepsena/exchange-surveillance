package com.exchange.engine.model;

/**
 * LIMIT  : Belirtilen fiyattan ya da daha iyisinden işlem yapar. Kalan kısım deftere yazılır.
 * MARKET : Fiyat belirtmez, eldeki en iyi fiyatlardan hemen işlem yapar.
 *          Kalan kısım deftere YAZILMAZ, iptal edilir (CancelReason.NO_LIQUIDITY).
 */
public enum OrderType {
    LIMIT,
    MARKET
}
