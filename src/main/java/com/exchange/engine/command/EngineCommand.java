package com.exchange.engine.command;

/**
 * Motora dışarıdan gelen her istek bir komuttur. Kafka'nın "orders" topic'inden okunan her mesaj
 * bunlardan birine çevrilir. "sealed" sayesinde switch tüm türleri ele almak zorunda.
 */
public sealed interface EngineCommand permits NewOrderCommand, CancelCommand {

    /** Komutun zamanı (epoch ms), dışarıdan gelir. Motor saat okumaz. */
    long timestamp();
}
