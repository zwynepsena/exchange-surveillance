package com.exchange.engine.event;

/**
 * Motorun dış dünyaya bildirdiği her şey bir olaydır.
 * İleride fraud/gözetim modülü (Bölüm B) tam olarak bu akışı dinleyecek.
 *
 * "sealed" sayesinde olay türleri bu listeyle sınırlı; switch ile hepsini ele aldığını derleyici kontrol eder.
 */
public sealed interface EngineEvent
        permits OrderAccepted, OrderRejected, TradeExecuted, OrderRested, OrderCancelled, CancelRejected {
}
