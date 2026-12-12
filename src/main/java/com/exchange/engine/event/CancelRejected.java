package com.exchange.engine.event;

/** İptal isteği yerine getirilemedi (ör. emir defterde yok: hiç olmamış, dolmuş ya da zaten iptal edilmiş). */
public record CancelRejected(long orderId, RejectReason reason) implements EngineEvent {
}
