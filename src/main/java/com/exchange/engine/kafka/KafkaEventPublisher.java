package com.exchange.engine.kafka;

import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.event.EventListener;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Motorun olaylarını "engine-events" topic'ine yazar. Motor bu sınıfı tanımaz;
 * yalnızca EventListener arayüzünü görür (testlerde RecordingListener, canlıda bu).
 *
 * send() ASENKRONDUR: olay hemen gönderilmez, producer'ın tamponuna girer. Bu yüzden
 * komut offset'i commit edilmeden ÖNCE flush() çağrılmalı (bkz. KafkaCommandConsumer).
 * Yoksa çökmede "komut işlendi sayıldı ama olayı hiç yazılmadı" durumu oluşur.
 *
 * Key = sembol (PLAN, Karar 10): aynı sembolün olayları aynı partition'a gider, sıra korunur.
 */
public final class KafkaEventPublisher implements EventListener {

    private final Producer<String, String> producer;
    private final JsonCodec codec;
    private final String topic;

    /** Asenkron gönderimlerden biri başarısız olursa burada tutulur; flush() bunu fırlatır. */
    private final AtomicReference<Exception> sendFailure = new AtomicReference<>();

    /** Replay sırasında true: olaylar zaten daha önce yayınlandı, tekrar yazılmaz (K3). */
    private boolean muted;

    public KafkaEventPublisher(Producer<String, String> producer, JsonCodec codec, String topic) {
        this.producer = producer;
        this.codec = codec;
        this.topic = topic;
    }

    /** Replay sırasında yayını kapatır / açar. Motor yine çalışır, defter yine kurulur; sadece Kafka'ya yazılmaz. */
    public void setMuted(boolean muted) {
        this.muted = muted;
    }

    @Override
    public void onEvent(EngineEvent event) {
        if (muted) {
            return;
        }
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, event.symbol(), codec.encodeEvent(event));
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                sendFailure.compareAndSet(null, exception);
            }
        });
    }

    /**
     * Tampondaki bütün olaylar Kafka'ya yazılana kadar bekler.
     * Herhangi biri yazılamadıysa hata fırlatır: çağıran taraf bu durumda offset'i COMMIT ETMEMELİ.
     */
    public void flush() {
        producer.flush();
        Exception failure = sendFailure.get();
        if (failure != null) {
            throw new IllegalStateException("Olay Kafka'ya yazılamadı", failure);
        }
    }
}
