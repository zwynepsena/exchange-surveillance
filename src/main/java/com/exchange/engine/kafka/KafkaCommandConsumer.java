package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * "orders" topic'ini okuyup komutları motora veren döngü. TEK THREAD'de çalışır (PLAN, Karar 4):
 * motor thread-safe değil ve olmasına gerek yok.
 *
 * Her poll turunda sıra (PLAN, kritik nokta 3):
 *   1. Gelen bütün komutları sırayla motora ver
 *   2. publisher.flush()  → bu komutların olayları Kafka'ya YAZILDI
 *   3. consumer.commitSync() → ancak şimdi "bu komutlar işlendi" de
 * Çökme 2 ile 3 arasında olursa komutlar yeniden işlenir (at-least-once). Tekrarı engellemek K3'ün işi.
 *
 * Bozuk mesajlar (JSON formatına uymayan ya da başka sembole ait olan) loglanır ve ATLANIR:
 * tek bir bozuk mesaj bütün borsayı durdurmamalı. Motorun kendi hataları (bug) ise atlanmaz,
 * döngüyü durdurur ve offset commit edilmez.
 */
public final class KafkaCommandConsumer implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(KafkaCommandConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    private final Consumer<String, String> consumer;
    private final MatchingEngine engine;
    private final KafkaEventPublisher publisher;
    private final JsonCodec codec;

    private volatile boolean running = true;
    private long skipped;

    public KafkaCommandConsumer(Consumer<String, String> consumer, MatchingEngine engine,
                                KafkaEventPublisher publisher, JsonCodec codec) {
        this.consumer = consumer;
        this.engine = engine;
        this.publisher = publisher;
        this.codec = codec;
    }

    /** shutdown() çağrılana kadar çalışır. Consumer'a abone olmak / partition atamak çağıranın işi. */
    @Override
    public void run() {
        try {
            while (running) {
                pollOnce(POLL_TIMEOUT);
            }
        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        }
    }

    /** Başka bir thread'den güvenle çağrılabilir: bekleyen poll'u uyandırır, döngü biter. */
    public void shutdown() {
        running = false;
        consumer.wakeup();
    }

    /** Tek bir poll turu. Testler döngüyü adım adım sürmek için bunu kullanır. İşlenen komut sayısını döndürür. */
    public int pollOnce(Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        if (records.isEmpty()) {
            return 0;
        }
        int processed = 0;
        for (ConsumerRecord<String, String> record : records) {
            if (handle(record)) {
                processed++;
            }
        }
        publisher.flush();
        consumer.commitSync();
        return processed;
    }

    /** Atlanan (bozuk ya da başka sembole ait) mesaj sayısı. */
    public long skippedCount() {
        return skipped;
    }

    private boolean handle(ConsumerRecord<String, String> record) {
        InboundCommand inbound;
        try {
            inbound = codec.decodeCommand(record.value());
        } catch (CommandFormatException e) {
            skip(record, e.getMessage());
            return false;
        }
        if (!engine.symbol().equals(inbound.symbol())) {
            skip(record, "Sembol bu motora ait değil: " + inbound.symbol());
            return false;
        }
        switch (inbound.command()) {
            case NewOrderCommand c -> engine.submit(c);
            case CancelCommand c -> engine.cancel(c);
        }
        return true;
    }

    private void skip(ConsumerRecord<String, String> record, String reason) {
        skipped++;
        log.warn("Mesaj atlandı (partition={}, offset={}): {}", record.partition(), record.offset(), reason);
    }
}
