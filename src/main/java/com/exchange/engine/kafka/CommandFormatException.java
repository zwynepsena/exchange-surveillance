package com.exchange.engine.kafka;

/** An "orders" message does not follow the JSON format (PLAN.md, decision 10). */
public final class CommandFormatException extends RuntimeException {

    public CommandFormatException(String message) {
        super(message);
    }

    public CommandFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
