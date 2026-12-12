package com.exchange.engine.command;

/** Defterde bekleyen bir emrin iptal isteği. */
public record CancelCommand(long orderId) {
}
