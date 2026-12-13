package com.exchange.engine.event;

/**
 * Everything the engine reports to the outside world is an event.
 * The surveillance module (part B) consumes exactly this stream.
 *
 * Because the interface is sealed, event types are limited to this list and the compiler checks that a switch
 * handles all of them.
 *
 * Fields common to every event (A2):
 *   symbol    : the symbol of the engine that produced the event (each symbol has its own engine). Used as the Kafka key.
 *   timestamp : the time of the COMMAND THAT CAUSED the event (epoch milliseconds). The engine never READS a clock;
 *               replaying the same command sequence produces the same events with the same times (determinism).
 */
public sealed interface EngineEvent
        permits OrderAccepted, OrderRejected, TradeExecuted, OrderRested, OrderCancelled, CancelRejected {

    String symbol();

    long timestamp();
}
