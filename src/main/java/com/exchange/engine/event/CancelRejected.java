package com.exchange.engine.event;

/** A cancel request could not be carried out (e.g. the order is not in the book: it never existed, filled or was already cancelled). */
public record CancelRejected(String symbol, long timestamp,
                            long orderId, RejectReason reason) implements EngineEvent {
}
