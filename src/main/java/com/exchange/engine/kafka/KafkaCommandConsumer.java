package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.OrderBooks;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The loop that reads the "orders" topic and feeds commands to the engines. Runs on a SINGLE THREAD
 * (PLAN.md, decision 4): the engine is not thread-safe and does not need to be.
 *
 * MULTIPLE SYMBOLS (B2, SIMULATION.md §4): every symbol has its own MatchingEngine and book, created when the
 * symbol's first command arrives. Which OrderBook implementation is used is the caller's choice (EngineApp: the
 * ORDER_BOOK environment variable); all implementations produce identical events. Each engine sees only its own symbol's commands, in arrival order (with
 * key = symbol, all commands of a symbol are on the same partition), so determinism is preserved.
 *
 * SYMBOL ↔ PARTITION: determinism relies on all commands of a symbol arriving, in order, from ONE partition
 * (producers must use key = symbol). The loop remembers the partition each symbol was first seen on; if the same
 * symbol shows up on another partition it STOPS with IllegalStateException (without committing). The order
 * between two partitions is undefined, so carrying on with such a stream could rebuild a different book on replay.
 *
 * Order of each poll round (PLAN.md, critical point 3):
 *   1. Feed all incoming commands to the engine, in order
 *   2. publisher.flush()  → the events of these commands are WRITTEN to Kafka
 *   3. offset commit      → only now say "these commands are processed"
 * If a crash happens between 2 and 3, that round's commands are processed again and their events are written
 * again (at-least-once). Because the engine is deterministic, the rewritten events are IDENTICAL; readers can
 * de-duplicate them (e.g. by tradeId).
 *
 * RESTART = REPLAY FROM THE BEGINNING (K3). prepare() sets "orders" to be read from the start. The rules below
 * apply to EACH PARTITION SEPARATELY (one partition may have finished replaying while another has not):
 *   - Commands before the previously committed offset are fed to the engine again (the book is rebuilt exactly)
 *     but their events are NOT PUBLISHED: they are already in engine-events.
 *   - Once the committed offset is reached, publishing continues normally.
 *   - No offset is committed while replay is in progress; otherwise the committed offset would move backwards and,
 *     after a crash in the middle of a replay, old events would be published again.
 * That is why "orders" must never be deleted (retention.ms=-1, docker-compose.yml).
 *
 * Malformed messages (unreadable JSON, unknown type, filtered-out symbol) are logged, SKIPPED and their offsets
 * committed: a single bad message must not stop the exchange, nor block it again after a restart.
 * Invalid ORDERS (e.g. quantity 0) are not malformed messages: they go to the engine and produce OrderRejected.
 * The engine's own errors (bugs) are not skipped: the loop stops and the offset is not committed. The book's
 * state can no longer be trusted, and carrying on with a wrong book is worse than stopping.
 */
public final class KafkaCommandConsumer implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(KafkaCommandConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    private final Consumer<String, String> consumer;
    private final KafkaEventPublisher publisher;
    private final JsonCodec codec;
    private final Predicate<String> acceptsSymbol;
    private final Supplier<OrderBook> books;

    /** symbol → engine. Only get/computeIfAbsent; no decision is ever made by iterating over it (determinism). */
    private final Map<String, MatchingEngine> engines = new HashMap<>();

    /** symbol → the partition its commands come from (where it was first seen). */
    private final Map<String, Integer> symbolPartition = new HashMap<>();

    /** partition → commands BEFORE this offset are replay (no events published). Empty = no replay. */
    private final Map<TopicPartition, Long> replayUntil = new HashMap<>();

    private volatile boolean running = true;
    private long skipped;
    private long replayed;

    /** Handles every symbol, with the default book (OrderBooks.DEFAULT). */
    public KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec) {
        this(consumer, publisher, codec, OrderBooks.named(null));
    }

    /** Handles every symbol; each symbol's book comes from `books`. */
    public KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec,
                                Supplier<OrderBook> books) {
        this(consumer, publisher, codec, symbol -> true, books);
    }

    /**
     * FOR TESTS ONLY: symbols rejected by acceptsSymbol are skipped and their offsets committed. Processes with
     * different filters sharing a consumer group would lose each other's commands, so this is not used in
     * production (EngineApp). It exists so that tests sharing one Kafka container can each keep to their own
     * symbol and their own group.
     */
    KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec,
                                Predicate<String> acceptsSymbol) {
        this(consumer, publisher, codec, acceptsSymbol, OrderBooks.named(null));
    }

    private KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec,
                                 Predicate<String> acceptsSymbol, Supplier<OrderBook> books) {
        this.consumer = consumer;
        this.publisher = publisher;
        this.codec = codec;
        this.acceptsSymbol = acceptsSymbol;
        this.books = books;
    }

    /** The symbol's engine; null if no command has arrived for that symbol yet. */
    public MatchingEngine engine(String symbol) {
        return engines.get(symbol);
    }

    /** Number of symbols that have an engine. */
    public int symbolCount() {
        return engines.size();
    }

    /**
     * Start-up: assigns every partition of "orders", records previously committed offsets as replay targets and
     * seeks to the beginning. Called ONCE before the loop (run / pollOnce).
     *
     * Direct assignment instead of group membership (subscribe): we are the only engine for these symbols and
     * want no rebalancing. Offset commits still go through group.id.
     *
     * @return total number of commands to replay (0 = the engine is running for the first time)
     */
    public long prepare() {
        List<TopicPartition> partitions = consumer.partitionsFor(Topics.ORDERS).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        consumer.assign(partitions);

        long total = 0;
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata c = committed.get(tp);
            if (c != null && c.offset() > 0) {
                replayUntil.put(tp, c.offset());
                total += c.offset();
            }
        }
        consumer.seekToBeginning(partitions);
        if (total > 0) {
            log.info("Replay starting: {} commands will be reprocessed from the start without publishing their events ({})", total, replayUntil);
        }
        return total;
    }

    /** Runs until shutdown() is called. prepare() must have been called first. */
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

    /** Safe to call from another thread: wakes up a pending poll and the loop ends. */
    public void shutdown() {
        running = false;
        consumer.wakeup();
    }

    /** A single poll round. Tests use it to drive the loop step by step. Returns the number of commands fed to engines. */
    public int pollOnce(Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        if (records.isEmpty()) {
            return 0;
        }
        int processed = 0;
        for (ConsumerRecord<String, String> record : records) {
            boolean replaying = isReplay(record);
            publisher.setMuted(replaying);
            if (handle(record, replaying)) {
                processed++;
                if (replaying) {
                    replayed++;
                }
            }
        }
        publisher.setMuted(false);
        publisher.flush();
        commitPastReplay(records.partitions());
        return processed;
    }

    /** Are there still commands left to replay? */
    public boolean isReplaying() {
        for (var e : replayUntil.entrySet()) {
            if (consumer.position(e.getKey()) < e.getValue()) {
                return true;
            }
        }
        return false;
    }

    /** Number of skipped messages (malformed or filtered out). */
    public long skippedCount() {
        return skipped;
    }

    /** Number of commands fed to engines again during replay. */
    public long replayedCount() {
        return replayed;
    }

    private boolean isReplay(ConsumerRecord<String, String> record) {
        Long until = replayUntil.get(new TopicPartition(record.topic(), record.partition()));
        return until != null && record.offset() < until;
    }

    /** Commits offsets only for partitions past their replay target (a commit never moves backwards). */
    private void commitPastReplay(Set<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition tp : partitions) {
            long position = consumer.position(tp);
            Long until = replayUntil.get(tp);
            if (until == null || position >= until) {
                offsets.put(tp, new OffsetAndMetadata(position));
                if (until != null) {
                    replayUntil.remove(tp);
                    log.info("Replay finished ({}): books rebuilt, publishing resumes", tp);
                }
            }
        }
        if (!offsets.isEmpty()) {
            consumer.commitSync(offsets);
        }
    }

    private boolean handle(ConsumerRecord<String, String> record, boolean replaying) {
        InboundCommand inbound;
        try {
            inbound = codec.decodeCommand(record.value());
        } catch (CommandFormatException e) {
            skip(record, e.getMessage(), replaying);
            return false;
        }
        if (!acceptsSymbol.test(inbound.symbol())) {
            skip(record, "Symbol is outside this process's filter: " + inbound.symbol(), replaying);
            return false;
        }
        checkPartition(inbound.symbol(), record);
        MatchingEngine engine = engines.computeIfAbsent(inbound.symbol(),
                symbol -> new MatchingEngine(symbol, books.get(), publisher));
        switch (inbound.command()) {
            case NewOrderCommand c -> engine.submit(c);
            case CancelCommand c -> engine.cancel(c);
        }
        return true;
    }

    private void checkPartition(String symbol, ConsumerRecord<String, String> record) {
        Integer expected = symbolPartition.putIfAbsent(symbol, record.partition());
        if (expected != null && expected != record.partition()) {
            throw new IllegalStateException("Symbol " + symbol + " was seen on partition " + expected + ", now on "
                    + record.partition() + " (offset " + record.offset() + "). Producers must use key = symbol;"
                    + " otherwise the symbol's command order is undefined.");
        }
    }

    private void skip(ConsumerRecord<String, String> record, String reason, boolean replaying) {
        skipped++;
        if (replaying) {
            log.debug("Message skipped (replay, partition={}, offset={}): {}", record.partition(), record.offset(), reason);
        } else {
            log.warn("Message skipped (partition={}, offset={}): {}", record.partition(), record.offset(), reason);
        }
    }
}
