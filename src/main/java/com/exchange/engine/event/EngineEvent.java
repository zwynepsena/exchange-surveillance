package com.exchange.engine.event;

/**
 * Motorun dış dünyaya bildirdiği her şey bir olaydır.
 * İleride fraud/gözetim modülü (Bölüm B) tam olarak bu akışı dinleyecek.
 *
 * "sealed" sayesinde olay türleri bu listeyle sınırlı; switch ile hepsini ele aldığını derleyici kontrol eder.
 *
 * Her olayın ortak alanları (A2):
 *   symbol    : olayı üreten motorun sembolü (her sembol için ayrı motor var). Kafka'da partition key olacak.
 *   timestamp : olayı DOĞURAN KOMUTUN zamanı (epoch milisaniye). Motor saati kendisi OKUMAZ;
 *               aynı komut dizisi replay edilince aynı olaylar, aynı zamanlarla üretilir (determinizm).
 */
public sealed interface EngineEvent
        permits OrderAccepted, OrderRejected, TradeExecuted, OrderRested, OrderCancelled, CancelRejected {

    String symbol();

    long timestamp();
}
