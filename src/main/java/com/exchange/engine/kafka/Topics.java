package com.exchange.engine.kafka;

/** Topic adları. docker-compose.yml'deki kafka-init'in oluşturduklarıyla aynı olmalı. */
public final class Topics {

    /** Motora giden komutlar. Aynı zamanda journal: hiç silinmez (retention.ms=-1). */
    public static final String ORDERS = "orders";

    /** Motorun ürettiği olaylar. Gözetim tarafı (Python) bunları okur. */
    public static final String ENGINE_EVENTS = "engine-events";

    private Topics() {
    }
}
