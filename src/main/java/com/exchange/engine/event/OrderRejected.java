package com.exchange.engine.event;

/** Emir doğrulamadan geçemedi. Bu emir için başka hiçbir olay üretilmez, deftere hiç dokunulmaz. */
public record OrderRejected(long orderId, long accountId, RejectReason reason) implements EngineEvent {
}
