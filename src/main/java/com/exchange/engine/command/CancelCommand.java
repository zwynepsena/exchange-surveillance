package com.exchange.engine.command;

/** Request to cancel an order resting in the book. timestamp: the command's time (epoch ms), supplied from outside. */
public record CancelCommand(long timestamp, long orderId) implements EngineCommand {
}
