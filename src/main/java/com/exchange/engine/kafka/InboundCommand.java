package com.exchange.engine.kafka;

import com.exchange.engine.command.EngineCommand;

/** A command read from Kafka and decoded, together with the symbol it targets. */
public record InboundCommand(String symbol, EngineCommand command) {
}
