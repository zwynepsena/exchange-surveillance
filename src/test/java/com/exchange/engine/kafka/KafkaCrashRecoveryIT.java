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
 * K3 çökme testi (PLAN): motoru rastgele bir anda öldür, yeniden başlat, defterin ve olay akışının
 * hiç çökmemiş bir motorla AYNI olduğunu doğrula. Gerçek Kafka (Docker) ile:  mvn verify
 *
 * İki çökme türü:
 *   AFTER_COMMIT  : bir tur tamamlanıp offset commit edildikten sonra. Olaylar birebir aynı olmalı, hiç tekrar yok.
 *   BEFORE_COMMIT : olaylar flush edildi ama offset commit EDİLEMEDİ. O turun olayları ikinci kez yazılır
 *                   (at-least-once). Tekrarlar birebir aynı olmalı; ayıklanınca akış referansla aynı.
 *
 * Testler aynı Kafka'yı paylaşır; her test kendi sembolünü kullanır. Böylece "orders"da başka sembollerin
 * komutları da bulunur ve motorun onları (replay dahil) atladığı da sınanmış olur.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaCrashRecoveryIT {

    static final int COMMANDS = 600;
    static final int BATCH = 25;   // max.poll.records: çökme noktası tur sınırına denk gelsin diye küçük

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.0.2");

    static final JsonCodec CODEC = new JsonCodec();
    static final TopicPartition ORDERS_0 = new TopicPartition(Topics.ORDERS, 0);

    enum Crash { AFTER_COMMIT, BEFORE_COMMIT }

    /**
     * Çökme simülasyonu: commit edilecek offset crashOffset'e ilk kez ulaştığında "süreç ölür".
     *   BEFORE_COMMIT: commit'ten ÖNCE ölür (olaylar flush edilmişti, offset yazılmadı)
     *   AFTER_COMMIT : commit'ten SONRA ölür
     */
    static final class CrashingConsumer extends KafkaConsumer<String, String> {
        private final long crashOffset;
        private final Crash crash;
        /** Ölürken commit edilmek istenen offset (BEFORE_COMMIT'te Kafka'ya yazılamayan). */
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

    @ParameterizedTest(name = "seed={0}, çökme={1}")
    @CsvSource({"1, AFTER_COMMIT", "2, AFTER_COMMIT", "3, BEFORE_COMMIT", "4, BEFORE_COMMIT"})
    @DisplayName("KRİTİK: çöküp yeniden başlayan motor, hiç çökmemiş motorla aynı defteri ve olayları üretir")
    void crashAndRecover(long seed, Crash crash) throws Exception {
        String symbol = "SYM-" + seed;
        String bootstrap = KAFKA.getBootstrapServers();
        List<EngineCommand> commands = randomCommands(seed);

        // Referans: aynı komutlar, hiç çökmeyen bellek içi motor. Her komutun kaç olay ürettiği de tutulur.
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
                "Senaryo tekrar gönderim içermeli (görülmüş id kümesinin replay ile kurulduğunu sınamak için)");

        // Komutları Kafka'ya yaz (ileride Python simülasyonu bunu yapacak)
        long startOffset;
        long endOffset;
        try (var probe = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            startOffset = probe.endOffsets(List.of(ORDERS_0)).get(ORDERS_0);   // önceki testlerin komutları bundan önce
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

        // 1. çalışma: bu sembolün komutlarının ortasında rastgele bir yerde öl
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
        }   // süreç "öldü": bellek içi defter kayboldu
        assertTrue(crashed, "Çökme noktasına ulaşılamadı");
        long committedAtCrash;
        try (var probe = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            committedAtCrash = probe.committed(Set.of(ORDERS_0)).get(ORDERS_0).offset();
        }

        // 2. çalışma: boş defterle aç, replay et, sona kadar işle
        OrderBook recoveredBook;
        try (var producer = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap));
             var consumer = new KafkaConsumer<String, String>(consumerProps(bootstrap, symbol))) {
            KafkaEventPublisher publisher = new KafkaEventPublisher(producer, CODEC, Topics.ENGINE_EVENTS);
            KafkaCommandConsumer loop = new KafkaCommandConsumer(consumer, publisher, CODEC, symbol::equals);
            assertTrue(loop.prepare() > 0, "Yeniden başlayınca replay olmalı");

            long deadline = System.currentTimeMillis() + 60_000;
            while (consumer.position(ORDERS_0) < endOffset && System.currentTimeMillis() < deadline) {
                loop.pollOnce(Duration.ofMillis(500));
            }
            assertEquals(endOffset, consumer.committed(Set.of(ORDERS_0)).get(ORDERS_0).offset());
            assertFalse(loop.isReplaying());
            recoveredBook = loop.engine(symbol).book();
        }

        // Defter: birebir aynı
        assertEquals(snapshot(reference.book()), snapshot(recoveredBook), "Kurtarılan defter referanstan farklı");

        // Olaylar
        List<String> actual = readEvents(bootstrap, symbol);
        List<String> deduplicated = new ArrayList<>(new LinkedHashSet<>(actual));
        assertEquals(expectedEvents, deduplicated, "Tekrarlar ayıklanınca olay akışı referansla aynı olmalı");
        if (crash == Crash.AFTER_COMMIT) {
            assertEquals(expectedEvents, actual, "Commit'ten sonra çökmede hiç tekrar olmamalı");
        } else {
            // Tekrar edenler TAM OLARAK commit edilemeyen son turun komutlarının olayları olmalı: ne eksik ne fazla
            int duplicates = 0;
            for (long off = committedAtCrash; off < crashing.attemptedOffset; off++) {
                duplicates += eventsPerCommand.get((int) (off - startOffset));
            }
            assertTrue(duplicates > 0, "Senaryo gerçekten oluşmadı: commit edilemeyen turda olay yok");
            assertEquals(expectedEvents.size() + duplicates, actual.size(),
                    "Yalnızca commit edilemeyen turun (offset " + committedAtCrash + ".." + crashing.attemptedOffset
                            + ") olayları tekrarlanmalı");
        }
    }

    // ------------------------------------------------------------------ yardımcılar

    static KafkaCommandConsumer newLoop(String symbol, KafkaConsumer<String, String> consumer,
                                        KafkaProducer<String, String> producer) {
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, CODEC, Topics.ENGINE_EVENTS);
        return new KafkaCommandConsumer(consumer, publisher, CODEC, symbol::equals);
    }

    /**
     * Testler aynı container'ı paylaşır: her test yalnızca kendi sembolünü işler (filtre) ve commit'leri
     * birbirine karışmasın diye kendi consumer group'unu kullanır.
     */
    static Properties consumerProps(String bootstrap, String symbol) {
        Properties p = EngineApp.consumerProps(bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-engine-test-" + symbol);
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(BATCH));
        return p;
    }

    /**
     * RandomizedEngineContractTest'e benzer, seed'li komut dizisi. Zaman = adım × 1000 ms.
     * %5'i daha önce gönderilmiş bir emrin kopyası (aynı hesap + clientOrderId): çökmeden sonra da
     * reddedilmeleri gerekir, yani görülmüş id kümesi replay ile doğru kurulmalı.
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

    /** Defterin karşılaştırılabilir tam dökümü: taraf, fiyat, FIFO sırasıyla emirler ve kalanları. */
    static List<String> snapshot(OrderBook book) {
        List<String> out = new ArrayList<>();
        for (Side side : Side.values()) {
            for (long price : book.priceLevels(side)) {
                for (Order o : book.ordersAt(side, price)) {
                    out.add(side + " " + price + " id=" + o.orderId() + " acc=" + o.accountId()
                            + " kalan=" + o.remainingQuantity() + " seq=" + o.sequence());
                }
            }
        }
        return out;
    }

    /** engine-events'i baştan okur, yalnızca bu sembolün olaylarını döndürür. */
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
