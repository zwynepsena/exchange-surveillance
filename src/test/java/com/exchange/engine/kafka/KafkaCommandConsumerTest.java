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
    BrokerLikeMockConsumer consumer;
    MockProducer<String, String> producer;
    KafkaCommandConsumer loop;
    long nextOffset;

    MatchingEngine engine;

    /**
     * MockConsumer, assign() çağrılınca commit edilmiş offset'leri SİLER. Gerçek Kafka'da commit'ler broker'da,
     * group.id'ye bağlı saklanır ve yeniden atamada kaybolmaz. Yeniden başlatmayı doğru taklit etmek için koruyoruz.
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
        consumer.updatePartitions(Topics.ORDERS, List.of(new PartitionInfo(Topics.ORDERS, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(ORDERS_0, 0L));

        // autoComplete=false: gönderimler biz "tamamlanana" kadar beklemede kalır; flush() hepsini tamamlar
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());

        startEngine();
        nextOffset = 0;
    }

    /** Taze defter ve motorla açılış (prepare). "Yeniden başlatma"yı taklit etmek için tekrar çağrılabilir. */
    void startEngine() {
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        engine = new MatchingEngine(SYM, new TreeMapOrderBook(), publisher);
        loop = new KafkaCommandConsumer(consumer, engine, publisher, codec);
        loop.prepare();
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
        send(SYM, NewOrderCommand.limit(1_000, 1, "o1", SELL, 100, 10));
        send(SYM, NewOrderCommand.limit(2_000, 2, "o2", BUY, 100, 4));

        assertEquals(2, loop.pollOnce(Duration.ZERO));

        assertEquals(List.of("OrderAccepted", "OrderRested", "OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().stream().allMatch(r -> r.topic().equals(Topics.ENGINE_EVENTS)));
        assertTrue(producer.history().stream().allMatch(r -> r.key().equals(SYM)));
        assertTrue(producer.history().get(3).value().contains("\"timestamp\":2000"));
    }

    @Test
    @DisplayName("KRİTİK: offset, olaylar Kafka'ya yazıldıktan (flush) SONRA commit edilir")
    void commitsOnlyAfterFlush() {
        send(SYM, NewOrderCommand.limit(1, 1, "o3", SELL, 100, 10));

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
        send(SYM, NewOrderCommand.limit(1, 1, "o4", SELL, 100, 10));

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
        send("ETH-TRY", NewOrderCommand.limit(1, 1, "o5", SELL, 100, 10));

        assertEquals(0, loop.pollOnce(Duration.ZERO));

        assertEquals(1, loop.skippedCount());
        assertTrue(producer.history().isEmpty());
    }

    // ------------------------------------------------------------------ K3: yeniden başlatma = baştan replay

    /** Önceki çalışmanın bu offset'e kadar commit ettiğini taklit eder ve motoru boş defterle yeniden açar. */
    void restartAfterCommitted(long offset) {
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(offset)));
        startEngine();
    }

    @Test
    @DisplayName("KRİTİK: yeniden başlayınca defter birebir kurulur, eski olaylar tekrar YAYINLANMAZ")
    void restartRebuildsBookWithoutRepublishing() {
        long sell = 1;   // motorun vereceği ilk orderId
        send(SYM, NewOrderCommand.limit(1_000, 1, "o6", SELL, 100, 10));   // offset 0: deftere yazılır
        send(SYM, NewOrderCommand.limit(2_000, 2, "o7", BUY, 100, 4));     // offset 1: 4 adet eşleşir, satışta 6 kalır
        send(SYM, new CancelCommand(3_000, sell));                     // offset 2: YENİ komut
        restartAfterCommitted(2);

        assertEquals(3, loop.pollOnce(Duration.ZERO));

        assertEquals(List.of("OrderCancelled"), eventTypes(), "Yalnızca offset 2'nin olayı yayınlanmalı");
        assertTrue(producer.history().get(0).value().contains("\"cancelledQuantity\":6"),
                "Kalan 6: defter replay ile doğru kurulmuş demektir (boş defter olsaydı CancelRejected çıkardı)");
        assertEquals(2, loop.replayedCount());
        assertEquals(3, committedOffset());
        assertEquals(0, engine.book().orderCount());
    }

    @Test
    @DisplayName("Replay sürerken offset commit edilmez (geriye gitmez); hedef geçilince yayın ve commit devam eder")
    void noCommitDuringReplay() {
        send(SYM, NewOrderCommand.limit(1, 1, "o8", SELL, 101, 1));   // 0
        send(SYM, NewOrderCommand.limit(2, 1, "o9", SELL, 102, 1));   // 1
        send(SYM, NewOrderCommand.limit(3, 1, "o10", SELL, 103, 1));   // 2
        restartAfterCommitted(5);

        loop.pollOnce(Duration.ZERO);   // yalnızca 0-2 geldi: hepsi replay

        assertTrue(producer.history().isEmpty());
        assertEquals(5, committedOffset(), "Replay ortasında commit edilen offset geriye gitmemeli");
        assertTrue(loop.isReplaying());

        send(SYM, NewOrderCommand.limit(4, 1, "o11", SELL, 104, 1));   // 3: replay
        send(SYM, NewOrderCommand.limit(5, 1, "o12", SELL, 105, 1));   // 4: replay
        send(SYM, NewOrderCommand.limit(6, 2, "o13", BUY, 101, 1));    // 5: YENİ, 101'deki satışla eşleşir
        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertEquals(6, committedOffset());
        assertFalse(loop.isReplaying());
        assertEquals(5, loop.replayedCount());
        assertEquals(102, engine.book().bestPrice(SELL));
    }

    @Test
    @DisplayName("Replay sırasındaki bozuk mesaj da atlanır; replay determinizmi bozulmaz")
    void malformedMessageDuringReplay() {
        send(SYM, NewOrderCommand.limit(1, 1, "o14", SELL, 100, 10));   // 0
        sendRaw("bozuk json");                                   // 1
        send(SYM, NewOrderCommand.limit(2, 2, "o15", BUY, 100, 10));    // 2: YENİ, orderId 2 olmalı
        restartAfterCommitted(2);

        loop.pollOnce(Duration.ZERO);

        assertEquals(1, loop.skippedCount());
        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().get(0).value().contains("\"orderId\":2,"),
                "Replay'de de aynı orderId'ler verilmeli (bozuk mesaj id tüketmez)");
    }

    @Test
    @DisplayName("KRİTİK: yeniden başlatmadan sonra gelen kopya hâlâ reddedilir (görülmüş id'ler replay ile kurulur)")
    void duplicateAfterRestartStillRejected() {
        send(SYM, NewOrderCommand.limit(1, 1, "sim-7", SELL, 100, 10));   // 0: önceki çalışmada kabul edildi
        send(SYM, NewOrderCommand.limit(2, 2, "sim-8", BUY, 100, 10));    // 1: tamamen eşleşti, defter boşaldı
        send(SYM, NewOrderCommand.limit(3, 1, "sim-7", SELL, 100, 10));   // 2: YENİ, ilk emrin kopyası
        restartAfterCommitted(2);

        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderRejected"), eventTypes());
        String rejected = producer.history().get(0).value();
        assertTrue(rejected.contains("\"clientOrderId\":\"sim-7\""), rejected);
        assertTrue(rejected.contains("\"reason\":\"DUPLICATE_CLIENT_ORDER_ID\""), rejected);
        assertEquals(0, engine.book().orderCount());
    }
}
