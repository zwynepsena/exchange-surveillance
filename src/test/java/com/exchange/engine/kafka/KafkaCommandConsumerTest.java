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
 * Komut döngüsünün davranışı, sahte (mock) Kafka ile. Docker gerekmez.
 * Gerçek Kafka ile uçtan uca test: KafkaPipelineIT (mvn verify).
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
    final long[] nextOffset = new long[2];   // partition başına sıradaki offset
    Predicate<String> symbolFilter = symbol -> true;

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
        // İki partition: çoğu test yalnızca 0'ı kullanır; çok partition'lı replay testleri ikisini de
        consumer.updatePartitions(Topics.ORDERS, List.of(
                new PartitionInfo(Topics.ORDERS, 0, null, null, null),
                new PartitionInfo(Topics.ORDERS, 1, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(ORDERS_0, 0L, ORDERS_1, 0L));

        // autoComplete=false: gönderimler biz "tamamlanana" kadar beklemede kalır; flush() hepsini tamamlar
        producer = new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());

        startEngine();
    }

    /** Boş defterlerle açılış (prepare). "Yeniden başlatma"yı taklit etmek için tekrar çağrılabilir. */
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
        loop = new KafkaCommandConsumer(consumer, publisher, codec);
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
    @DisplayName("Sembol filtresi dışındaki komut atlanır, offset'i yine de geçilir")
    void filteredSymbolIsSkipped() {
        symbolFilter = SYM::equals;
        startEngine();
        send(SYM2, NewOrderCommand.limit(1, 1, "o5", SELL, 100, 10));

        assertEquals(0, loop.pollOnce(Duration.ZERO));

        assertEquals(1, loop.skippedCount());
        assertTrue(producer.history().isEmpty());
        assertNull(loop.engine(SYM2), "Filtre dışı sembol için motor oluşturulmamalı");
        assertEquals(1, committedOffset());
    }

    // ------------------------------------------------------------------ B2: çok sembol

    @Test
    @DisplayName("İki sembol araya karışık gelse de defterleri, id'leri ve clientOrderId kümeleri ayrıdır")
    void symbolsHaveSeparateEngines() {
        send(SYM, NewOrderCommand.limit(1, 1, "x", SELL, 100, 10));    // BTC: orderId 1, deftere
        send(SYM2, NewOrderCommand.limit(2, 2, "y", BUY, 100, 10));    // ETH: karşısı boş, eşleşMEmeli
        send(SYM2, NewOrderCommand.limit(3, 1, "x", SELL, 200, 5));    // ETH: aynı hesap+cid başka sembolde
        send(SYM, new CancelCommand(4, 2));                            // BTC'de orderId 2 yok

        assertEquals(4, loop.pollOnce(Duration.ZERO));

        assertEquals(2, loop.symbolCount());
        assertEquals(1, loop.engine(SYM).book().orderCount());
        assertEquals(2, loop.engine(SYM2).book().orderCount());
        assertEquals(List.of("OrderAccepted", "OrderRested",
                        "OrderAccepted", "OrderRested",
                        "OrderAccepted", "OrderRested",
                        "CancelRejected"),
                eventTypes(), "Hiç trade olmamalı; kopya reddi de olmamalı (cid kümesi sembol başına)");
        assertTrue(producer.history().get(2).value().contains("\"orderId\":1,"),
                "ETH motorunun id sayacı BTC'den bağımsız 1'den başlamalı");
        assertEquals(List.of(SYM, SYM, SYM2, SYM2, SYM2, SYM2, SYM),
                producer.history().stream().map(ProducerRecord::key).toList());
    }

    @Test
    @DisplayName("Yeniden başlatmada her sembolün defteri kendi komutlarıyla kurulur")
    void restartRebuildsEverySymbol() {
        send(SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));    // 0
        send(SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 50, 3));     // 1
        send(SYM2, NewOrderCommand.limit(3, 3, "c", BUY, 50, 1));      // 2: ETH'de 1 eşleşir, 2 kalır
        send(SYM2, new CancelCommand(4, 1));                           // 3: YENİ, ETH orderId 1
        send(SYM, new CancelCommand(5, 1));                            // 4: YENİ, BTC orderId 1
        restartAfterCommitted(3);

        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderCancelled", "OrderCancelled"), eventTypes());
        assertTrue(producer.history().get(0).value().contains("\"cancelledQuantity\":2"));
        assertTrue(producer.history().get(1).value().contains("\"cancelledQuantity\":10"));
        assertEquals(List.of(SYM2, SYM), producer.history().stream().map(ProducerRecord::key).toList());
    }

    @Test
    @DisplayName("Üretim döngüsü (EngineApp) filtresizdir: her sembolü işler, sabit group'u kullanır")
    void engineAppLoopHandlesEverySymbol() {
        loop = EngineApp.newLoop(consumer, producer);
        loop.prepare();
        send(SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 1));
        send(SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 100, 1));
        send("SIM-D001", NewOrderCommand.limit(3, 3, "c", SELL, 100, 1));

        assertEquals(3, loop.pollOnce(Duration.ZERO));

        assertEquals(0, loop.skippedCount(), "Hiçbir sembol atlanıp commit edilmemeli");
        assertEquals(3, loop.symbolCount());
        assertEquals("matching-engine", EngineApp.consumerProps("x:1").get("group.id"));
    }

    @Test
    @DisplayName("KRİTİK: aynı sembol ikinci bir partition'da görünürse döngü commit etmeden durur")
    void symbolOnSecondPartitionStops() {
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));
        loop.pollOnce(Duration.ZERO);
        assertEquals(1, committedOffset(ORDERS_0));

        sendTo(1, SYM2, NewOrderCommand.limit(2, 2, "b", SELL, 100, 10));   // başka sembol, p1: sorun yok
        sendTo(1, SYM, NewOrderCommand.limit(3, 3, "c", BUY, 100, 10));     // BTC ama p1: yanlış key

        IllegalStateException e = assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertTrue(e.getMessage().contains(SYM), e.getMessage());
        assertEquals(-1, committedOffset(ORDERS_1), "Hatalı tur commit edilmemeli");
        assertEquals(1, loop.engine(SYM).book().orderCount(), "Yanlış partition'daki komut motora verilmemeli");
    }

    @Test
    @DisplayName("Partition kontrolü replay sırasında da çalışır")
    void symbolOnSecondPartitionStopsDuringReplay() {
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));
        sendTo(1, SYM, NewOrderCommand.limit(2, 2, "b", BUY, 100, 10));
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(1), ORDERS_1, new OffsetAndMetadata(1)));
        startEngine();

        assertThrows(IllegalStateException.class, () -> loop.pollOnce(Duration.ZERO));
        assertTrue(producer.history().isEmpty());
    }

    // ------------------------------------------------------------------ B2: çok partition'lı replay

    @Test
    @DisplayName("KRİTİK: susturma partition başına: p0 replay'i bitince yayınlar, p1 hâlâ replay'de susar")
    void replayMutingIsPerPartition() {
        // p0 = BTC, p1 = ETH. Önceki çalışma p0'ı 1'e, p1'i 3'e kadar commit etmiş.
        sendTo(0, SYM, NewOrderCommand.limit(1, 1, "a", SELL, 100, 10));    // p0@0 replay
        sendTo(0, SYM, NewOrderCommand.limit(2, 2, "b", BUY, 100, 4));      // p0@1 YENİ: trade
        sendTo(1, SYM2, NewOrderCommand.limit(3, 3, "c", SELL, 50, 5));     // p1@0 replay
        sendTo(1, SYM2, NewOrderCommand.limit(4, 4, "d", BUY, 50, 2));      // p1@1 replay (trade susmalı)
        consumer.commitSync(Map.of(ORDERS_0, new OffsetAndMetadata(1), ORDERS_1, new OffsetAndMetadata(3)));
        startEngine();

        loop.pollOnce(Duration.ZERO);

        // Global bir "replay sürüyor" bayrağı olsaydı p0@1 de susardı; tek offset'e bakılsaydı p1@1 yayınlanırdı
        assertEquals(List.of("OrderAccepted", "TradeExecuted"), eventTypes());
        assertTrue(producer.history().stream().allMatch(r -> r.key().equals(SYM)));
        assertEquals(2, committedOffset(ORDERS_0), "Replay'i biten p0 commit edilir");
        assertEquals(3, committedOffset(ORDERS_1), "Replay'i süren p1'in commit'i geriye (2'ye) gitmemeli");
        assertTrue(loop.isReplaying());

        sendTo(1, SYM2, NewOrderCommand.limit(5, 5, "e", BUY, 50, 1));      // p1@2 replay
        sendTo(1, SYM2, NewOrderCommand.limit(6, 6, "f", BUY, 50, 9));      // p1@3 YENİ: kalan 2 ile eşleşir
        loop.pollOnce(Duration.ZERO);

        assertEquals(List.of("OrderAccepted", "TradeExecuted", "OrderAccepted", "TradeExecuted", "OrderRested"),
                eventTypes());
        assertTrue(producer.history().get(3).value().contains("\"quantity\":2"),
                "p1 defteri replay ile doğru kurulmuş olmalı (5 - 2 - 1 = 2 kalan)");
        assertEquals(4, committedOffset(ORDERS_1));
        assertFalse(loop.isReplaying());
        assertEquals(4, loop.replayedCount());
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
        assertEquals(0, engine().book().orderCount());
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
        assertEquals(102, engine().book().bestPrice(SELL));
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
        assertEquals(0, engine().book().orderCount());
    }
}
