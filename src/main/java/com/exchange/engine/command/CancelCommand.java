package com.exchange.engine.command;

/** Defterde bekleyen bir emrin iptal isteği. timestamp: komutun zamanı (epoch ms), dışarıdan gelir. */
public record CancelCommand(long timestamp, long orderId) implements EngineCommand {
}
