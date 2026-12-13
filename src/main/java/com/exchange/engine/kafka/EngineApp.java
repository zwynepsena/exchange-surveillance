package com.exchange.engine.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Motoru Kafka'ya bağlı çalıştırır. Bir süreç = bir thread; her sembolün kendi motoru ve defteri var.
 *
 *   docker compose up -d
 *   mvn -q compile exec:exec
 *
 * Ayarlar (ortam değişkeni):
 *   KAFKA_BOOTSTRAP : varsayılan localhost:9092
 *   ENGINE_SYMBOLS  : virgülle ayrılmış sembol listesi; boşsa (varsayılan) gelen bütün semboller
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
        String symbolsEnv = System.getenv().getOrDefault("ENGINE_SYMBOLS", "").trim();
        Set<String> symbols = Arrays.stream(symbolsEnv.split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
        Predicate<String> acceptsSymbol = symbols.isEmpty() ? s -> true : symbols::contains;
        String symbolsLabel = symbols.isEmpty() ? "hepsi" : String.join(",", symbols);

        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(bootstrap));
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(bootstrap));

        JsonCodec codec = new JsonCodec();
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        KafkaCommandConsumer loop = new KafkaCommandConsumer(consumer, publisher, codec, acceptsSymbol);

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
            log.info("Motor çalışıyor: semboller={}, kafka={}, {} → {}", symbolsLabel, bootstrap, Topics.ORDERS, Topics.ENGINE_EVENTS);
            loop.run();
        } finally {
            consumer.close();
            producer.close();
            log.info("Kapandı. Replay edilen: {}, atlanan mesaj: {}", loop.replayedCount(), loop.skippedCount());
        }
    }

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
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-engine");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Offset'i biz commit ediyoruz, olaylar yazıldıktan SONRA (KafkaCommandConsumer)
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return p;
    }
}
