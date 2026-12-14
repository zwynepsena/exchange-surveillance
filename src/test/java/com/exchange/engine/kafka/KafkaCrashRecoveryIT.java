package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.TreeMapOrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * K3 crash test (PLAN): kill the engine at a random moment, restart it, and verify that the book and the event
 * stream are THE SAME as those of an engine that never crashed. With real Kafka (Docker):  mvn verify
 *
 * Two kinds of crash:
 *   AFTER_COMMIT  : after a round completed and its offset was committed. Events must be identical, no repeats.
 *   BEFORE_COMMIT : events were flushed but the offset could NOT be committed. That round's events are written
 *                   twice (at-least-once). The repeats must be identical; de-duplicated, the stream equals the reference.
 *
 * Tests share one Kafka; each uses its own symbol. So "orders" also holds other symbols' commands, which also
 * tests that the engine skips them (including during replay).
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaCrashRecoveryIT {

    static final int COMMANDS = 600;
    static final int BATCH = 25;   // max.poll.records: small, so the crash point falls on a round boundary

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.0.2");

    static final JsonCodec CODEC = new JsonCodec();
    static final TopicPartition ORDERS_0 = new TopicPartition(Topics.ORDERS, 0);

    enum Crash { AFTER_COMMIT, BEFORE_COMMIT }

    /**
     * Crash simulation: the first time the offset to commit reaches crashOffset, "the process dies".
     *   BEFORE_COMMIT: dies BEFORE the commit (events were flushed, the offset was not written)
     *   AFTER_COMMIT : dies AFTER the commit
     */
    static final class CrashingConsumer extends KafkaConsumer<String, String> {
        private final long crashOffset;
        private final Crash crash;
        /** The offset it tried to commit when it died (never written to Kafka with BEFORE_COMMIT). */
        long attemptedOffset = -1;

        CrashingConsumer(Properties props, long crashOffset, Crash crash) {
            super(props);
            this.crashOffset = crashOffset;
            this.crash = crash;
        }

        @Override
        public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            OffsetAndMetadata o = offsets.get(ORDERS_0);
            boolean dies = o != null && o.offset() >= crashOffset;
            if (dies) {
                attemptedOffset = o.offset();
            }
            if (dies && crash == Crash.BEFORE_COMMIT) {
                throw new SimulatedCrash();
            }
            super.commitSync(offsets);
            if (dies) {
                throw new SimulatedCrash();
            }
        }
    }

    static final class SimulatedCrash extends RuntimeException {
    }

    @BeforeAll
    static void createTopics() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(Topics.ORDERS, 1, (short) 1),
                    new NewTopic(Topics.ENGINE_EVENTS, 1, (short) 1))).all().get();
        }
    }

    @ParameterizedTest(name = "seed={0}, crash={1}")
    @CsvSource({"1, AFTER_COMMIT", "2, AFTER_COMMIT", "3, BEFORE_COMMIT", "4, BEFORE_COMMIT"})
    @DisplayName("CRITICAL: an engine that crashes and restarts produces the same book and events as one that never crashed")
    void crashAndRecover(long seed, Crash crash) throws Exception {
        String symbol = "SYM-" + seed;
        String bootstrap = KAFKA.getBootstrapServers();
        List<EngineCommand> commands = randomCommands(seed);

        // Reference: the same commands through an in-memory TreeMap engine that never crashes (the engine under test
        // uses the default book, ArrayOrderBook). Events per command are recorded too.
        List<String> expectedEvents = new ArrayList<>();
        List<Integer> eventsPerCommand = new ArrayList<>();
        MatchingEngine reference = new MatchingEngine(symbol, new TreeMapOrderBook(),
                e -> expectedEvents.add(CODEC.encodeEvent(e)));
        for (EngineCommand c : commands) {
            int before = expectedEvents.size();
            switch (c) {
                case NewOrderCommand n -> reference.submit(n);
                case CancelCommand x -> reference.cancel(x);
            }
            eventsPerCommand.add(expectedEvents.size() - before);
        }
        assertTrue(expectedEvents.stream().anyMatch(e -> e.contains("DUPLICATE_CLIENT_ORDER_ID")),
                "The scenario must contain resends (to test that the seen-id set is rebuilt by replay)");

        // Write the commands to Kafka (the Python simulator does this in practice)
        long startOffset;
        long endOffset;
        try (var probe = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            startOffset = probe.endOffsets(List.of(ORDERS_0)).get(ORDERS_0);   // earlier tests' commands come before this
        }
        try (var p = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap))) {
            for (EngineCommand c : commands) {
                p.send(new ProducerRecord<>(Topics.ORDERS, symbol, CODEC.encodeCommand(symbol, c)));
            }
            p.flush();
        }
        try (var probe = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            endOffset = probe.endOffsets(List.of(ORDERS_0)).get(ORDERS_0);
        }

        // Run 1: die at a random point in the middle of this symbol's commands
        long crashOffset = startOffset + BATCH + new Random(seed).nextInt(COMMANDS - 3 * BATCH);
        boolean crashed = false;
        CrashingConsumer crashing = new CrashingConsumer(consumerProps(bootstrap, symbol), crashOffset, crash);
        try (var producer = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap));
             crashing) {
            KafkaCommandConsumer loop = newLoop(symbol, crashing, producer);
            loop.prepare();
            long deadline = System.currentTimeMillis() + 60_000;
            while (System.currentTimeMillis() < deadline) {
                loop.pollOnce(Duration.ofMillis(500));
            }
        } catch (SimulatedCrash expected) {
            crashed = true;
        }   // the process "died": the in-memory book is gone
        assertTrue(crashed, "The crash point was never reached");
        long committedAtCrash;
        try (var probe = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            committedAtCrash = probe.committed(Set.of(ORDERS_0)).get(ORDERS_0).offset();
        }

        // Run 2: start with an empty book, replay, process to the end
        OrderBook recoveredBook;
        try (var producer = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap));
             var consumer = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            KafkaEventPublisher publisher = new KafkaEventPublisher(producer, CODEC, Topics.ENGINE_EVENTS);
            KafkaCommandConsumer loop = new KafkaCommandConsumer(consumer, publisher, CODEC, symbol::equals);
            assertTrue(loop.prepare() > 0, "A restart must replay");

            long deadline = System.currentTimeMillis() + 60_000;
            while (consumer.position(ORDERS_0) < endOffset && System.currentTimeMillis() < deadline) {
                loop.pollOnce(Duration.ofMillis(500));
            }
            assertEquals(endOffset, consumer.committed(Set.of(ORDERS_0)).get(ORDERS_0).offset());
            assertFalse(loop.isReplaying());
            recoveredBook = loop.engine(symbol).book();
        }

        // Book: identical
        assertEquals(snapshot(reference.book()), snapshot(recoveredBook), "The recovered book differs from the reference");

        // Events
        List<String> actual = readEvents(bootstrap, symbol);
        List<String> deduplicated = new ArrayList<>(new LinkedHashSet<>(actual));
        assertEquals(expectedEvents, deduplicated, "After de-duplication the event stream must equal the reference");
        if (crash == Crash.AFTER_COMMIT) {
            assertEquals(expectedEvents, actual, "A crash after the commit must cause no repeats");
        } else {
            // The repeats must be EXACTLY the events of the last, uncommitted round: no fewer, no more
            int duplicates = 0;
            for (long off = committedAtCrash; off < crashing.attemptedOffset; off++) {
                duplicates += eventsPerCommand.get((int) (off - startOffset));
            }
            assertTrue(duplicates > 0, "The scenario did not really happen: the uncommitted round has no events");
            assertEquals(expectedEvents.size() + duplicates, actual.size(),
                    "Only the events of the uncommitted round (offset " + committedAtCrash + ".." + crashing.attemptedOffset
                            + ") may be repeated");
        }
    }

    // ------------------------------------------------------------------ helpers

    static KafkaCommandConsumer newLoop(String symbol, KafkaConsumer<String, String> consumer,
                                        KafkaProducer<String, String> producer) {
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, CODEC, Topics.ENGINE_EVENTS);
        return new KafkaCommandConsumer(consumer, publisher, CODEC, symbol::equals);
    }

    /**
     * Tests share one container: each test processes only its own symbol (filter) and uses its own consumer group
     * so that commits do not mix.
     */
    static Properties consumerProps(String bootstrap, String symbol) {
        Properties p = EngineApp.consumerProps(bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-engine-test-" + symbol);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(BATCH));
        return p;
    }

    /**
     * A seeded command sequence similar to RandomizedEngineContractTest. Time = step × 1000 ms.
     * 5% are duplicates of an earlier order (same account + clientOrderId): they must be rejected after a crash too,
     * so the seen-id set must be rebuilt correctly by replay.
     */
    static List<EngineCommand> randomCommands(long seed) {
        Random rnd = new Random(seed);
        List<EngineCommand> out = new ArrayList<>();
        List<NewOrderCommand> sent = new ArrayList<>();
        long nextOrderId = 1;
        for (int step = 0; step < COMMANDS; step++) {
            long ts = 1_000L * step;
            int dice = rnd.nextInt(100);
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            long acc = rnd.nextInt(10);
            NewOrderCommand order;
            if (dice < 20 && nextOrderId > 1) {
                out.add(new CancelCommand(ts, 1 + rnd.nextInt((int) (nextOrderId - 1))));
                continue;
            } else if (dice < 25 && !sent.isEmpty()) {
                NewOrderCommand prev = sent.get(rnd.nextInt(sent.size()));
                order = NewOrderCommand.limit(ts, prev.accountId(), prev.clientOrderId(), side, 90 + rnd.nextInt(21), 1 + rnd.nextInt(50));
            } else if (dice < 35) {
                order = NewOrderCommand.market(ts, acc, "g" + step, side, 1 + rnd.nextInt(50));
            } else {
                order = NewOrderCommand.limit(ts, acc, "g" + step, side, 90 + rnd.nextInt(21), 1 + rnd.nextInt(50));
            }
            out.add(order);
            sent.add(order);
            nextOrderId++;
        }
        return out;
    }

    /** A comparable full dump of the book: side, price, and orders with their remainders in FIFO order. */
    static List<String> snapshot(OrderBook book) {
        List<String> out = new ArrayList<>();
        for (Side side : Side.values()) {
            for (long price : book.priceLevels(side)) {
                for (Order o : book.ordersAt(side, price)) {
                    out.add(side + " " + price + " id=" + o.orderId() + " acc=" + o.accountId()
                            + " remaining=" + o.remainingQuantity() + " seq=" + o.sequence());
                }
            }
        }
        return out;
    }

    /** Reads engine-events from the beginning and returns only this symbol's events. */
    static List<String> readEvents(String bootstrap, String symbol) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        TopicPartition events0 = new TopicPartition(Topics.ENGINE_EVENTS, 0);
        List<String> out = new ArrayList<>();
        try (var reader = new KafkaConsumer<String, String>(p)) {
            reader.assign(List.of(events0));
            reader.seekToBeginning(List.of(events0));
            long end = reader.endOffsets(List.of(events0)).get(events0);
            long deadline = System.currentTimeMillis() + 30_000;
            while (reader.position(events0) < end && System.currentTimeMillis() < deadline) {
                reader.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (symbol.equals(r.key())) {
                        out.add(r.value());
                    }
                });
            }
        }
        return out;
    }
}
