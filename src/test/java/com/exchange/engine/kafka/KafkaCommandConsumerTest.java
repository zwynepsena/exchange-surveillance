package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Behaviour of the command loop, with mock Kafka. No Docker needed.
 * End-to-end test with real Kafka: KafkaPipelineIT (mvn verify).
 */
class KafkaCommandConsumerTest {

    static final String SYM = "BTC-TRY";
    static final String SYM2 = "ETH-TRY";
    static final TopicPartition ORDERS_0 = new TopicPartition(Topics.ORDERS, 0);
    static final TopicPartition ORDERS_1 = new TopicPartition(Topics.ORDERS, 1);

    final JsonCodec codec = new JsonCodec();
    BrokerLikeMockConsumer consumer;
    MockProducer<String, String> producer;
    KafkaCommandConsumer loop;
    final long[] nextOffset = new long[2];   // next offset per partition
    Predicate<String> symbolFilter = symbol -> true;

    /**
     * MockConsumer DELETES committed offsets when assign() is called. In real Kafka commits are stored on the broker
     * per group.id and survive reassignment. We keep them so restarts are simulated correctly.
     */
    static final class BrokerLikeMockConsumer extends MockConsumer<String, String> {
        BrokerLikeMockConsumer() {
            super("earliest");
        }

        @Override
        public synchronized void assign(Collection<TopicPartition> partitions) {
            Map<TopicPartition, OffsetAndMetadata> saved = new HashMap<>(committed(assignment()));
            saved.values().removeIf(Objects::isNull);
            super.assign(partitions);
            commitSync(saved);
        }
    }

    @BeforeEach
    void setUp() {
        consumer = new BrokerLikeMockConsumer();
        // Two partitions: most tests use only 0; the multi-partition replay tests use both
        consumer.updatePartitions(Topics.ORDERS, List.of(
                new PartitionInfo(Topics.ORDERS, 0, null, null, null),
                new PartitionInfo(Topics.ORDERS, 1, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(ORDERS_0, 0L, ORDERS_1, 0L));

        // autoComplete=false: sends stay pending until we "complete" them; flush() completes them all
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());

        startEngine();
    }

    /** Start-up with empty books (prepare). Can be called again to simulate a "restart". */
    void startEngine() {
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        loop = new KafkaCommandConsumer(consumer, publisher, codec, symbolFilter);
        loop.prepare();
    }

    MatchingEngine engine() {
        return loop.engine(SYM);
    }

    void send(String symbol, EngineCommand cmd) {
        sendTo(0, symbol, cmd);
    }

    void sendTo(int partition, String symbol, EngineCommand cmd) {
        consumer.addRecord(new ConsumerRecord<>(Topics.ORDERS, partition, nextOffset[partition]++, symbol,
                codec.encodeCommand(symbol, cmd)));
    }

    void sendRaw(String json) {
        consumer.addRecord(new ConsumerRecord<>(Topics.ORDERS, 0, nextOffset[0]++, SYM, json));
    }

    List<String> eventTypes() {
        return producer.history().stream()
                .map(ProducerRecord::value)
                .map(v -> v.replaceAll(".*\"type\":\"(\\w+)\".*", "$1"))
                .toList();
    }

    long committedOffset() {
        return committedOffset(ORDERS_0);
    }

    long committedOffset(TopicPartition tp) {
        var c = consumer.committed(Set.of(tp)).get(tp);
        return c == null ? -1 : c.offset();
    }

    @Test
    @DisplayName("Commands go to the engine, events are written to engine-events with key=symbol")
    void commandsBecomeEvents() {
        send(SYM, NewOrderCommand.limit(1_000, 1, "o1", SELL, 100, 10));
        send(SYM, NewOrderCommand.limit(2_000, 2, "o2", BUY, 100, 4));

        assertEquals(2, loop.pollOnce(Duration.ZERO));

        assertEquals(List.of("OrderAccepted", "OrderRested", "OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().stream().allMatch(r -> r.topic().equals(Topics.ENGINE_EVENTS)));
        assertTrue(producer.history().stream().allMatch(r -> r.key().equals(SYM)));
        assertTrue(producer.history().get(3).value().contains("\"timestamp\":2000"));
    }

    @Test
    @DisplayName("CRITICAL: the offset is committed AFTER the events are written to Kafka (flush)")
    void commitsOnlyAfterFlush() {
        send(SYM, NewOrderCommand.limit(1, 1, "o3", SELL, 100, 10));

        loop.pollOnce(Duration.ZERO);

        assertFalse(producer.completeNext(), "flush() should have completed every send");
        assertEquals(1, committedOffset(), "The next offset to read (1) must be committed");
    }

    @Test
    @DisplayName("If an event cannot be written, the offset is NOT committed (the command will be reprocessed)")
    void sendFailureBlocksCommit() {
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer()) {
            @Override
            public synchronized void flush() {
                while (errorNext(new RuntimeException("no broker"))) { }
            }
        };
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        loop = new KafkaCommandConsumer(consumer, publisher, codec);
        send(SYM, NewOrderCommand.limit(1, 1, "o4", SELL, 100, 10));

        assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertEquals(-1, committedOffset());
    }

    @Test
    @DisplayName("A malformed message is skipped, the loop keeps going, later commands are processed")
    void malformedMessageIsSkipped() {
        sendRaw("{\"v\":1,\"type\":\"NewOrder\",\"price\":100.5}");
        sendRaw("broken json");
        send(SYM, new CancelCommand(1, 999));

        assertEquals(1, loop.pollOnce(Duration.ZERO));

        assertEquals(2, loop.skippedCount());
        assertEquals(List.of("CancelRejected"), eventTypes());
        assertEquals(3, committedOffset(), "Skipped messages also count as passed");
    }

    @Test
    @DisplayName("A command outside the symbol filter is skipped, but its offset is still passed")
    void filteredSymbolIsSkipped() {
        symbolFilter = SYM::equals;
        startEngine();
        send(SYM2, NewOrderCommand.limit(1, 1, "o5", SELL, 100, 10));

        assertEquals(0, loop.pollOnce(Duration.ZERO));

        assertEquals(1, loop.skippedCount());
        assertTrue(producer.history().isEmpty());
        assertNull(loop.engine(SYM2), "No engine may be created for a filtered-out symbol");
        assertEquals(1, committedOffset());
    }

    // ------------------------------------------------------------------ B2: multiple symbols

    @Test
    @DisplayName("Two interleaved symbols keep separate books, ids and clientOrderId sets")
    void symbolsHaveSeparateEngines() {
        send(SYM, NewOrderCommand.limit(1, 1, "x", SELL, 100, 10));    // BTC: orderId 1, rests
        send(SYM2, NewOrderCommand.limit(2, 2, "y", BUY, 100, 10));    // ETH: opposite side empty, must NOT match
        send(SYM2, NewOrderCommand.limit(3, 1, "x", SELL, 200, 5));    // ETH: same account+cid on another symbol
        send(SYM, new CancelCommand(4, 2));                            // no orderId 2 on BTC

        assertEquals(4, loop.pollOnce(Duration.ZERO));

        assertEquals(2, loop.symbolCount());
        assertEquals(1, loop.engine(SYM).book().orderCount());
        assertEquals(2, loop.engine(SYM2).book().orderCount());
        assertEquals(List.of("OrderAccepted", "OrderRested",
                        "OrderAccepted", "OrderRested",
                        "OrderAccepted", "OrderRested",
                        "CancelRejected"),
                eventTypes(), "No trades and no duplicate rejection (the cid set is per symbol)");
        assertTrue(producer.history().get(2).value().contains("\"orderId\":1,"),
                "The ETH engine's id counter must start at 1, independent of BTC");
        assertEquals(List.of(SYM, SYM, SYM2, SYM2, SYM2, SYM2, SYM),
                producer.history().stream().map(ProducerRecord::key).toList());
    }

    @Test
    @DisplayName("On restart every symbol's book is rebuilt from its own commands")
    void restartRebuildsEverySymbol() {
        send(SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));    // 0
        send(SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 50, 3));     // 1
        send(SYM2, NewOrderCommand.limit(3, 3, "c", BUY, 50, 1));      // 2: 1 matches on ETH, 2 remain
        send(SYM2, new CancelCommand(4, 1));                           // 3: NEW, ETH orderId 1
        send(SYM, new CancelCommand(5, 1));                            // 4: NEW, BTC orderId 1
        restartAfterCommitted(3);

        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderCancelled", "OrderCancelled"), eventTypes());
        assertTrue(producer.history().get(0).value().contains("\"cancelledQuantity\":2"));
        assertTrue(producer.history().get(1).value().contains("\"cancelledQuantity\":10"));
        assertEquals(List.of(SYM2, SYM), producer.history().stream().map(ProducerRecord::key).toList());
    }

    @Test
    @DisplayName("The production loop (EngineApp) has no filter: it handles every symbol and uses the fixed group")
    void engineAppLoopHandlesEverySymbol() {
        loop = EngineApp.newLoop(consumer, producer);
        loop.prepare();
        send(SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 1));
        send(SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 100, 1));
        send("SIM-D001", NewOrderCommand.limit(3, 3, "c", SELL, 100, 1));

        assertEquals(3, loop.pollOnce(Duration.ZERO));

        assertEquals(0, loop.skippedCount(), "No symbol may be skipped and committed");
        assertEquals(3, loop.symbolCount());
        assertEquals("ArrayOrderBook", loop.engine(SYM).book().getClass().getSimpleName(), "array is the default");
        assertEquals("matching-engine", EngineApp.consumerProps("x:1").get("group.id"));
    }

    @Test
    @DisplayName("Both books in the production loop publish exactly the same events; the default loop uses ArrayOrderBook")
    void arrayBookPublishesTheSameEvents() {
        List<EngineCommand> cmds = List.of(
                NewOrderCommand.limit(1, 1, "a", SELL, 100, 10),
                NewOrderCommand.limit(2, 2, "b", SELL, 101, 5),
                NewOrderCommand.limit(3, 3, "c", BUY, 101, 12),       // sweeps two levels
                NewOrderCommand.limit(4, 2, "b", BUY, 90, 1),         // duplicate clientOrderId
                NewOrderCommand.market(5, 2, "d", BUY, 50),           // self-trade prevention against its own ask
                new CancelCommand(6, 2),
                new CancelCommand(7, 42));
        Map<String, List<String>> published = new HashMap<>();
        for (String book : List.of("treemap", "array")) {
            setUp();
            loop = EngineApp.newLoop(consumer, producer, com.exchange.engine.book.OrderBooks.named(book));
            loop.prepare();
            cmds.forEach(c -> send(SYM, c));
            loop.pollOnce(Duration.ZERO);
            assertEquals(book.equals("array") ? "ArrayOrderBook" : "TreeMapOrderBook",
                    engine().book().getClass().getSimpleName());
            published.put(book, producer.history().stream().map(ProducerRecord::value).toList());
        }
        assertFalse(published.get("treemap").isEmpty());
        assertEquals(published.get("treemap"), published.get("array"));
    }

    @Test
    @DisplayName("CRITICAL: if the same symbol shows up on a second partition, the loop stops without committing")
    void symbolOnSecondPartitionStops() {
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));
        loop.pollOnce(Duration.ZERO);
        assertEquals(1, committedOffset(ORDERS_0));

        sendTo(1, SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 100, 10));   // another symbol, p1: fine
        sendTo(1, SYM, NewOrderCommand.limit(3, 3, "c", BUY, 100, 10));     // BTC but p1: wrong key

        IllegalStateException e = assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertTrue(e.getMessage().contains(SYM), e.getMessage());
        assertEquals(-1, committedOffset(ORDERS_1), "The failed round must not be committed");
        assertEquals(1, loop.engine(SYM).book().orderCount(), "The command on the wrong partition must not reach the engine");
    }

    @Test
    @DisplayName("The partition check also works during replay")
    void symbolOnSecondPartitionStopsDuringReplay() {
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));
        sendTo(1, SYM, NewOrderCommand.limit(2, 2, "b", BUY, 100, 10));
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(1), ORDERS_1, new OffsetAndMetadata(1)));
        startEngine();

        assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertTrue(producer.history().isEmpty());
    }

    // ------------------------------------------------------------------ B2: multi-partition replay

    @Test
    @DisplayName("CRITICAL: muting is per partition: p0 publishes once its replay ends, p1 stays muted while still replaying")
    void replayMutingIsPerPartition() {
        // p0 = BTC, p1 = ETH. The previous run committed p0 up to 1 and p1 up to 3.
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));    // p0@0 replay
        sendTo(0, SYM, NewOrderCommand.limit(2, 2, "b", BUY, 100, 4));      // p0@1 NEW: trade
        sendTo(1, SYM2, NewOrderCommand.limit(3, 3, "c", SELL, 50, 5));     // p1@0 replay
        sendTo(1, SYM2, NewOrderCommand.limit(4, 4, "d", BUY, 50, 2));      // p1@1 replay (the trade must be muted)
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(1), ORDERS_1, new OffsetAndMetadata(3)));
        startEngine();

        loop.pollOnce(Duration.ZERO);

        // With a global "replaying" flag p0@1 would also be muted; with a single offset p1@1 would be published
        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().stream().allMatch(r -> r.key().equals(SYM)));
        assertEquals(2, committedOffset(ORDERS_0), "p0, whose replay is finished, is committed");
        assertEquals(3, committedOffset(ORDERS_1), "The commit of p1, still replaying, must not move back (to 2)");
        assertTrue(loop.isReplaying());

        sendTo(1, SYM2, NewOrderCommand.limit(5, 5, "e", BUY, 50, 1));      // p1@2 replay
        sendTo(1, SYM2, NewOrderCommand.limit(6, 6, "f", BUY, 50, 9));      // p1@3 NEW: matches the remaining 2
        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderAccepted", "TradeExecuted", "OrderAccepted", "TradeExecuted", "OrderRested"),
                eventTypes());
        assertTrue(producer.history().get(3).value().contains("\"quantity\":2"),
                "p1's book must be rebuilt correctly by replay (5 - 2 - 1 = 2 remaining)");
        assertEquals(4, committedOffset(ORDERS_1));
        assertFalse(loop.isReplaying());
        assertEquals(4, loop.replayedCount());
    }

    // ------------------------------------------------------------------ K3: restart = replay from the beginning

    /** Simulates a previous run that committed up to this offset and restarts the engine with an empty book. */
    void restartAfterCommitted(long offset) {
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(offset)));
        startEngine();
    }

    @Test
    @DisplayName("CRITICAL: after a restart the book is rebuilt exactly and old events are NOT PUBLISHED again")
    void restartRebuildsBookWithoutRepublishing() {
        long sell = 1;   // the first orderId the engine will assign
        send(SYM, NewOrderCommand.limit(1_000, 1, "o6", SELL, 100, 10));   // offset 0: rests
        send(SYM, NewOrderCommand.limit(2_000, 2, "o7", BUY, 100, 4));     // offset 1: 4 match, 6 remain on the sell
        send(SYM, new CancelCommand(3_000, sell));                     // offset 2: NEW command
        restartAfterCommitted(2);

        assertEquals(3, loop.pollOnce(Duration.ZERO));

        assertEquals(List.of("OrderCancelled"), eventTypes(), "Only the event of offset 2 may be published");
        assertTrue(producer.history().get(0).value().contains("\"cancelledQuantity\":6"),
                "Remaining 6: the book was rebuilt correctly by replay (an empty book would give CancelRejected)");
        assertEquals(2, loop.replayedCount());
        assertEquals(3, committedOffset());
        assertEquals(0, engine().book().orderCount());
    }

    @Test
    @DisplayName("No offset is committed during replay (it never moves back); past the target, publishing and commits resume")
    void noCommitDuringReplay() {
        send(SYM, NewOrderCommand.limit(1, 1, "o8", SELL, 101, 1));   // 0
        send(SYM, NewOrderCommand.limit(2, 1, "o9", SELL, 102, 1));   // 1
        send(SYM, NewOrderCommand.limit(3, 1, "o10", SELL, 103, 1));   // 2
        restartAfterCommitted(5);

        loop.pollOnce(Duration.ZERO);   // only 0-2 arrived: all replay

        assertTrue(producer.history().isEmpty());
        assertEquals(5, committedOffset(), "The committed offset must not move back in the middle of a replay");
        assertTrue(loop.isReplaying());

        send(SYM, NewOrderCommand.limit(4, 1, "o11", SELL, 104, 1));   // 3: replay
        send(SYM, NewOrderCommand.limit(5, 1, "o12", SELL, 105, 1));   // 4: replay
        send(SYM, NewOrderCommand.limit(6, 2, "o13", BUY, 101, 1));    // 5: NEW, matches the sell at 101
        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertEquals(6, committedOffset());
        assertFalse(loop.isReplaying());
        assertEquals(5, loop.replayedCount());
        assertEquals(102, engine().book().bestPrice(SELL));
    }

    @Test
    @DisplayName("A malformed message during replay is skipped too; replay stays deterministic")
    void malformedMessageDuringReplay() {
        send(SYM, NewOrderCommand.limit(1, 1, "o14", SELL, 100, 10));   // 0
        sendRaw("broken json");                                   // 1
        send(SYM, NewOrderCommand.limit(2, 2, "o15", BUY, 100, 10));    // 2: NEW, must get orderId 2
        restartAfterCommitted(2);

        loop.pollOnce(Duration.ZERO);

        assertEquals(1, loop.skippedCount());
        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().get(0).value().contains("\"orderId\":2,"),
                "Replay must assign the same orderIds (a malformed message uses no id)");
    }

    @Test
    @DisplayName("CRITICAL: a duplicate arriving after a restart is still rejected (seen ids are rebuilt by replay)")
    void duplicateAfterRestartStillRejected() {
        send(SYM, NewOrderCommand.limit(1, 1, "sim-7", SELL, 100, 10));   // 0: accepted in the previous run
        send(SYM, NewOrderCommand.limit(2, 2, "sim-8", BUY, 100, 10));    // 1: fully matched, the book emptied
        send(SYM, NewOrderCommand.limit(3, 1, "sim-7", SELL, 100, 10));   // 2: NEW, a duplicate of the first order
        restartAfterCommitted(2);

        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderRejected"), eventTypes());
        String rejected = producer.history().get(0).value();
        assertTrue(rejected.contains("\"clientOrderId\":\"sim-7\""), rejected);
        assertTrue(rejected.contains("\"reason\":\"DUPLICATE_CLIENT_ORDER_ID\""), rejected);
        assertEquals(0, engine().book().orderCount());
    }
}
