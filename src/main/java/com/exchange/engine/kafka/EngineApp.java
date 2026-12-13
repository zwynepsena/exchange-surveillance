package com.exchange.engine.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Motoru Kafka'ya bağlı çalıştırır. Bir süreç = bir thread; her sembolün kendi motoru ve defteri var.
 * Süreç "orders"taki BÜTÜN sembolleri işler. Sembol filtresi bilerek yok: aynı consumer group'ta farklı
 * filtreli iki süreç, birbirinin sembollerini "atla + commit et" ile sessizce kaybederdi. Sembolleri
 * süreçlere bölmek gerekirse bu, partition sahipliğiyle (subscribe + rebalance) yapılmalı, filtreyle değil.
 *
 *   docker compose up -d
 *   mvn -q compile exec:exec
 *
 * Ayarlar (ortam değişkeni):
 *   KAFKA_BOOTSTRAP : varsayılan localhost:9092
 *
 * Yeniden başlatma güvenli (K3): motor her açılışta "orders"ı en baştan replay eder, defter
 * kapanmadan önceki hâline birebir döner, daha önce yayınlanmış olaylar tekrar yazılmaz
 * (bkz. KafkaCommandConsumer). Snapshot yok: emir sayısı az olduğu için baştan okumak saniyeler sürer.
 *
 * Her şeyi sıfırlamak için (journal dahil!): docker compose down -v && docker compose up -d
 */
public final class EngineApp {

    private static final Logger log = LoggerFactory.getLogger(EngineApp.class);

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(bootstrap));
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(bootstrap));
        KafkaCommandConsumer loop = newLoop(consumer, producer);

        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Kapanıyor...");
            loop.shutdown();
            try {
                mainThread.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            loop.prepare();
            log.info("Motor çalışıyor: kafka={}, {} → {}", bootstrap, Topics.ORDERS, Topics.ENGINE_EVENTS);
            loop.run();
        } finally {
            consumer.close();
            producer.close();
            log.info("Kapandı. Replay edilen: {}, atlanan mesaj: {}", loop.replayedCount(), loop.skippedCount());
        }
    }

    /** Üretimdeki döngü: filtresiz, bütün semboller. */
    static KafkaCommandConsumer newLoop(org.apache.kafka.clients.consumer.Consumer<String, String> consumer,
                                        org.apache.kafka.clients.producer.Producer<String, String> producer) {
        JsonCodec codec = new JsonCodec();
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        return new KafkaCommandConsumer(consumer, publisher, codec);
    }

    static final String GROUP_ID = "matching-engine";

    static Properties producerProps(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // acks=all + idempotence: yeniden denemelerde olay çiftlenmez ve sırası bozulmaz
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
        // Offset'i biz commit ediyoruz, olaylar yazıldıktan SONRA (KafkaCommandConsumer)
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return p;
    }
}
