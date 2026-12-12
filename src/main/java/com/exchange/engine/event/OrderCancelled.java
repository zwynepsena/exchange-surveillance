package com.exchange.engine.event;

/** Emrin kalan kısmı iptal edildi. cancelledQuantity = iptal anındaki kalan miktar. */
public record OrderCancelled(long orderId, long cancelledQuantity, CancelReason reason) implements EngineEvent {
}
