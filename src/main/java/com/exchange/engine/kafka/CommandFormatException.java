package com.exchange.engine.kafka;

/** "orders" mesajı JSON formatına (PLAN, Karar 10) uymuyor. */
public final class CommandFormatException extends RuntimeException {

    public CommandFormatException(String message) {
        super(message);
    }

    public CommandFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
