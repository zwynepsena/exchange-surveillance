package com.exchange.engine.kafka;

import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.event.EventListener;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Writes the engine's events to the "engine-events" topic. The engine does not know this class;
 * it only sees the EventListener interface (RecordingListener in tests, this class in production).
 *
 * send() is ASYNCHRONOUS: an event is not sent immediately but goes into the producer's buffer. So flush() must be
 * called BEFORE the command offset is committed (see KafkaCommandConsumer). Otherwise a crash could leave
 * "command counted as processed, but its events never written".
 *
 * Key = symbol (PLAN.md, decision 10): events of the same symbol go to the same partition and keep their order.
 */
public final class KafkaEventPublisher implements EventListener {

    private final Producer<String, String> producer;
    private final JsonCodec codec;
    private final String topic;

    /** If one of the asynchronous sends fails it is kept here; flush() throws it. */
    private final AtomicReference<Exception> sendFailure = new AtomicReference<>();

    /** True during replay: the events were already published before and are not written again (K3). */
    private boolean muted;

    public KafkaEventPublisher(Producer<String, String> producer, JsonCodec codec, String topic) {
        this.producer = producer;
        this.codec = codec;
        this.topic = topic;
    }

    /** Turns publishing off / on during replay. The engine still runs and the book is still rebuilt; nothing is written to Kafka. */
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
     * Waits until every buffered event has been written to Kafka.
     * Throws if any of them could not be written: in that case the caller must NOT COMMIT the offset.
     */
    public void flush() {
        producer.flush();
        Exception failure = sendFailure.get();
        if (failure != null) {
            throw new IllegalStateException("Failed to write event to Kafka", failure);
        }
    }
}
