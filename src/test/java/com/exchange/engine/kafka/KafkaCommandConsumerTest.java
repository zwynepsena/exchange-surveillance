package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.TreeMapOrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.EngineCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Komut döngüsünün davranışı, sahte (mock) Kafka ile. Docker gerekmez.
 * Gerçek Kafka ile uçtan uca test: KafkaPipelineIT (mvn verify).
 */
class KafkaCommandConsumerTest {

    static final String SYM = "BTC-TRY";
    static final TopicPartition ORDERS_0 = new TopicPartition(Topics.ORDERS, 0);

    final JsonCodec codec = new JsonCodec();
    MockConsumer<String, String> consumer;
    MockProducer<String, String> producer;
    KafkaCommandConsumer loop;
    long nextOffset;

    @BeforeEach
    void setUp() {
        consumer = new MockConsumer<>("earliest");
        consumer.assign(List.of(ORDERS_0));
        consumer.updateBeginningOffsets(Map.of(ORDERS_0, 0L));

        // autoComplete=false: gönderimler biz "tamamlanana" kadar beklemede kalır; flush() hepsini tamamlar
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());

        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        MatchingEngine engine = new MatchingEngine(SYM, new TreeMapOrderBook(), publisher);
        loop = new KafkaCommandConsumer(consumer, engine, publisher, codec);
        nextOffset = 0;
    }

    void send(String symbol, EngineCommand cmd) {
        sendRaw(codec.encodeCommand(symbol, cmd));
    }

    void sendRaw(String json) {
        consumer.addRecord(new ConsumerRecord<>(Topics.ORDERS, 0, nextOffset++, SYM, json));
    }

    List<String> eventTypes() {
        return producer.history().stream()
                .map(ProducerRecord::value)
                .map(v -> v.replaceAll(".*\"type\":\"(\\w+)\".*", "$1"))
                .toList();
    }

    long committedOffset() {
        var c = consumer.committed(Set.of(ORDERS_0)).get(ORDERS_0);
        return c == null ? -1 : c.offset();
    }

    @Test
    @DisplayName("Komutlar motora gider, olaylar engine-events'e key=sembol ile yazılır")
    void commandsBecomeEvents() {
        send(SYM, NewOrderCommand.limit(1_000, 1, SELL, 100, 10));
        send(SYM, NewOrderCommand.limit(2_000, 2, BUY, 100, 4));

        assertEquals(2, loop.pollOnce(Duration.ZERO));

        assertEquals(List.of("OrderAccepted", "OrderRested", "OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().stream().allMatch(r -> r.topic().equals(Topics.ENGINE_EVENTS)));
        assertTrue(producer.history().stream().allMatch(r -> r.key().equals(SYM)));
        assertTrue(producer.history().get(3).value().contains("\"timestamp\":2000"));
    }

    @Test
    @DisplayName("KRİTİK: offset, olaylar Kafka'ya yazıldıktan (flush) SONRA commit edilir")
    void commitsOnlyAfterFlush() {
        send(SYM, NewOrderCommand.limit(1, 1, SELL, 100, 10));

        loop.pollOnce(Duration.ZERO);

        assertFalse(producer.completeNext(), "flush() bütün gönderimleri tamamlamış olmalıydı");
        assertEquals(1, committedOffset(), "Bir sonraki okunacak offset (1) commit edilmeli");
    }

    @Test
    @DisplayName("Olay yazılamazsa offset commit EDİLMEZ (komut yeniden işlenecek)")
    void sendFailureBlocksCommit() {
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer()) {
            @Override
            public synchronized void flush() {
                while (errorNext(new RuntimeException("broker yok"))) { }
            }
        };
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        loop = new KafkaCommandConsumer(consumer,
                new MatchingEngine(SYM, new TreeMapOrderBook(), publisher), publisher, codec);
        send(SYM, NewOrderCommand.limit(1, 1, SELL, 100, 10));

        assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertEquals(-1, committedOffset());
    }

    @Test
    @DisplayName("Bozuk mesaj atlanır, döngü durmaz, sonraki komutlar işlenir")
    void malformedMessageIsSkipped() {
        sendRaw("{\"v\":1,\"type\":\"NewOrder\",\"price\":100.5}");
        sendRaw("bozuk json");
        send(SYM, new CancelCommand(1, 999));

        assertEquals(1, loop.pollOnce(Duration.ZERO));

        assertEquals(2, loop.skippedCount());
        assertEquals(List.of("CancelRejected"), eventTypes());
        assertEquals(3, committedOffset(), "Atlanan mesajlar da geçilmiş sayılır");
    }

    @Test
    @DisplayName("Başka sembole ait komut atlanır")
    void otherSymbolIsSkipped() {
        send("ETH-TRY", NewOrderCommand.limit(1, 1, SELL, 100, 10));

        assertEquals(0, loop.pollOnce(Duration.ZERO));

        assertEquals(1, loop.skippedCount());
        assertTrue(producer.history().isEmpty());
    }
}
