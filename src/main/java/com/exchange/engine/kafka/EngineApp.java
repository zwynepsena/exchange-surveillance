package com.exchange.engine.kafka;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.OrderBooks;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.function.Supplier;

/**
 * Runs the engine connected to Kafka. One process = one thread; every symbol has its own engine and book.
 * The process handles EVERY symbol in "orders". There is deliberately no symbol filter: two processes with
 * different filters in the same consumer group would silently lose each other's symbols by "skip + commit".
 * If symbols ever need to be split across processes, that must be done with partition ownership
 * (subscribe + rebalance), not a filter.
 *
 *   docker compose up -d
 *   mvn -q compile exec:exec
 *
 * Settings (environment variables):
 *   KAFKA_BOOTSTRAP : default localhost:9092
 *   ORDER_BOOK      : array (default) or treemap. Both books produce identical events (part D,
 *                     reports/d/BENCHMARK.md), so switching never changes the output or the replay.
 *
 * Restarts are safe (K3): on every start the engine replays "orders" from the beginning, the book returns exactly
 * to its state before shutdown, and events published earlier are not written again (see KafkaCommandConsumer).
 * No snapshots: with this few orders, reading from the start takes seconds.
 *
 * To reset everything (including the journal!): docker compose down -v && docker compose up -d
 */
public final class EngineApp {

    private static final Logger log = LoggerFactory.getLogger(EngineApp.class);

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        String bookName = OrderBooks.canonicalName(System.getenv(OrderBooks.ENV_VAR));   // refuses unknown names
        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(bootstrap));
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(bootstrap));
        KafkaCommandConsumer loop = newLoop(consumer, producer, OrderBooks.named(bookName));

        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down...");
            loop.shutdown();
            try {
                mainThread.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            loop.prepare();
            log.info("Engine running: kafka={}, {} → {}, book={}", bootstrap, Topics.ORDERS, Topics.ENGINE_EVENTS,
                    bookName);
            loop.run();
        } finally {
            consumer.close();
            producer.close();
            log.info("Stopped. Replayed: {}, skipped messages: {}", loop.replayedCount(), loop.skippedCount());
        }
    }

    /** The production loop: no filter, every symbol, the default book. */
    static KafkaCommandConsumer newLoop(org.apache.kafka.clients.consumer.Consumer<String, String> consumer,
                                        org.apache.kafka.clients.producer.Producer<String, String> producer) {
        return newLoop(consumer, producer, OrderBooks.named(null));
    }

    /** The production loop: no filter, every symbol, books from `books`. */
    static KafkaCommandConsumer newLoop(org.apache.kafka.clients.consumer.Consumer<String, String> consumer,
                                        org.apache.kafka.clients.producer.Producer<String, String> producer,
                                        Supplier<OrderBook> books) {
        JsonCodec codec = new JsonCodec();
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        return new KafkaCommandConsumer(consumer, publisher, codec, books);
    }

    static final String GROUP_ID = "matching-engine";

    static Properties producerProps(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // acks=all + idempotence: retries never duplicate or reorder events
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        return p;
    }

    static Properties consumerProps(String bootstrap) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // We commit offsets ourselves, AFTER the events are written (KafkaCommandConsumer)
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return p;
    }
}
