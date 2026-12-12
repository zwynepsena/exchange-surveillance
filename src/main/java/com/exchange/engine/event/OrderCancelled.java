package com.exchange.engine.event;

/** Emrin kalan kısmı iptal edildi. cancelledQuantity = iptal anındaki kalan miktar. */
public record OrderCancelled(String symbol, long timestamp,
                            long orderId, long cancelledQuantity, CancelReason reason) implements EngineEvent {
}
