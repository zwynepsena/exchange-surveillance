package com.exchange.engine.kafka;

/** Topic names. Must match the topics created by kafka-init in docker-compose.yml. */
public final class Topics {

    /** Commands to the engine. Also the journal: never deleted (retention.ms=-1). */
    public static final String ORDERS = "orders";

    /** Events produced by the engine. The surveillance side (Python) reads these. */
    public static final String ENGINE_EVENTS = "engine-events";

    private Topics() {
    }
}
