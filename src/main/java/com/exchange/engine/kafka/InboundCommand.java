package com.exchange.engine.kafka;

import com.exchange.engine.command.EngineCommand;

/** Kafka'dan okunup çözülmüş komut ve hedeflediği sembol. */
public record InboundCommand(String symbol, EngineCommand command) {
}
