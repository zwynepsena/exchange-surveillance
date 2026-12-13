package com.exchange.engine.event;

/** Emir doğrulamadan geçemedi. Bu emir için başka hiçbir olay üretilmez, deftere hiç dokunulmaz. */
public record OrderRejected(String symbol, long timestamp,
                            long orderId, long accountId, String clientOrderId,
                            RejectReason reason) implements EngineEvent {
}
