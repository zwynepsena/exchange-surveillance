package com.exchange.engine.event;

/** Receives the events the engine produces. Tests collect them in a list; in production they are written to Kafka. */
@FunctionalInterface
public interface EventListener {
    void onEvent(EngineEvent event);
}
