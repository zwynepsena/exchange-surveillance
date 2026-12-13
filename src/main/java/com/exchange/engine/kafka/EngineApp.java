package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.TreeMapOrderBook;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Motoru Kafka'ya bağlı çalıştırır. Bir süreç = bir sembol = bir thread.
 *
 *   docker compose up -d
 *   mvn -q compile exec:exec
 *
 * Ayarlar (ortam değişkeni):
 *   KAFKA_BOOTSTRAP : varsayılan localhost:9092
 *   ENGINE_SYMBOL   : varsayılan BTC-TRY
 *
 * K2 SINIRI: Defter yalnızca bellekte. Daha önce commit edilmiş bir offset varsa (motor daha önce
 * çalışmış demektir) defter boş başlayacağı için motor yanlış sonuç üretir. Bu yüzden öyle bir durumda
 * BAŞLAMAYI REDDEDER. Snapshot + replay ile yeniden başlatma K3'te gelecek.
 * O zamana kadar sıfırlamak için: docker compose down -v && docker compose up -d
 */
public final class EngineApp {

    private static final Logger log = LoggerFactory.getLogger(EngineApp.class);

    public static void main(String[] args) throws InterruptedException {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        String symbol = System.getenv().getOrDefault("ENGINE_SYMBOL", "BTC-TRY");

        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(bootstrap));
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(bootstrap, symbol));

        JsonCodec codec = new JsonCodec();
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
        MatchingEngine engine = new MatchingEngine(symbol, new TreeMapOrderBook(), publisher);
        KafkaCommandConsumer loop = new KafkaCommandConsumer(consumer, engine, publisher, codec);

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
            assignAllPartitions(consumer);
            log.info("Motor çalışıyor: symbol={}, kafka={}, {} → {}", symbol, bootstrap, Topics.ORDERS, Topics.ENGINE_EVENTS);
            loop.run();
        } finally {
            consumer.close();
            producer.close();
            log.info("Kapandı. Atlanan mesaj sayısı: {}", loop.skippedCount());
        }
    }

    /**
     * Grup üyeliği (subscribe) yerine partition'ları doğrudan atar: bu sembolün tek motoru biziz,
     * rebalance istemiyoruz. Offset commit'i yine group.id üzerinden çalışır.
     */
    private static void assignAllPartitions(KafkaConsumer<String, String> consumer) {
        List<TopicPartition> partitions = consumer.partitionsFor(Topics.ORDERS).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        consumer.assign(partitions);

        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        String previous = committed.entrySet().stream()
                .filter(e -> e.getValue() != null && e.getValue().offset() > 0)
                .map(e -> e.getKey() + "@" + e.getValue().offset())
                .collect(Collectors.joining(", "));
        if (!previous.isEmpty()) {
            throw new IllegalStateException("Bu motor daha önce çalışmış (commit edilmiş offset: " + previous + "). "
                    + "Defter bellekte tutulduğu için boş defterle devam etmek yanlış sonuç verir; yeniden başlatma K3'te gelecek. "
                    + "Sıfırlamak için: docker compose down -v && docker compose up -d");
        }
        consumer.seekToBeginning(partitions);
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

    static Properties consumerProps(String bootstrap, String symbol) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-engine-" + symbol);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Offset'i biz commit ediyoruz, olaylar yazıldıktan SONRA (KafkaCommandConsumer)
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return p;
    }
}
