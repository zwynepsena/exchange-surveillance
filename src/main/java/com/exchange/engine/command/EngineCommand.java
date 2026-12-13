package com.exchange.engine.command;

/**
 * Every request coming into the engine from outside is a command. Each message read from Kafka's "orders"
 * topic is turned into one of these. Because the interface is sealed, a switch must handle every type.
 */
public sealed interface EngineCommand permits NewOrderCommand, CancelCommand {

    /** The command's time (epoch ms), supplied from outside. The engine never reads a clock. */
    long timestamp();
}
