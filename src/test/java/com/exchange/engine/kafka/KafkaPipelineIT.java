package com.exchange.engine.kafka;

import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static com.exchange.engine.model.Side.BUY;
import static com.exchange.engine.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.*;

/**
 * End to end: real Kafka (Docker) → KafkaCommandConsumer → MatchingEngine → KafkaEventPublisher → real Kafka.
 * Docker must be running:  mvn verify
 * Without Docker the test is skipped (not counted as a failure).
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaPipelineIT {

    static final String SYM = "BTC-TRY";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.0.2");

    @BeforeAll
    static void createTopics() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(Topics.ORDERS, 1, (short) 1),
                    new NewTopic(Topics.ENGINE_EVENTS, 1, (short) 1))).all().get();
        }
    }

    @Test
    @DisplayName("Commands are read from Kafka, events written to Kafka, and only then is the offset committed")
    void endToEnd() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        JsonCodec codec = new JsonCodec();

        // 1. Send commands from outside (as the Python simulator does)
        try (var p = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap))) {
            p.send(new ProducerRecord<>(Topics.ORDERS, SYM, codec.encodeCommand(SYM, NewOrderCommand.limit(1_000, 1, "o1", SELL, 10_000_000, 10))));
            p.send(new ProducerRecord<>(Topics.ORDERS, SYM, codec.encodeCommand(SYM, NewOrderCommand.limit(2_000, 2, "o2", BUY, 10_000_000, 4))));
            p.send(new ProducerRecord<>(Topics.ORDERS, SYM, "{\"bozuk\": true}"));
            p.send(new ProducerRecord<>(Topics.ORDERS, SYM, codec.encodeCommand(SYM, new CancelCommand(3_000, 1))));
        }

        // 2. Connect the engine to real Kafka and run it until the commands are consumed
        TopicPartition orders0 = new TopicPartition(Topics.ORDERS, 0);
        try (var producer = new KafkaProducer<String, String>(EngineApp.producerProps(bootstrap));
             var consumer = new KafkaConsumer<String, String>(EngineApp.consumerProps(bootstrap))) {
            consumer.assign(List.of(orders0));
            consumer.seekToBeginning(List.of(orders0));

            KafkaEventPublisher publisher = new KafkaEventPublisher(producer, codec, Topics.ENGINE_EVENTS);
            KafkaCommandConsumer loop = new KafkaCommandConsumer(consumer, publisher, codec);

            int processed = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (processed < 3 && System.currentTimeMillis() < deadline) {
                processed += loop.pollOnce(Duration.ofMillis(500));
            }
            assertEquals(3, processed);
            assertEquals(1, loop.skippedCount());

            var committed = consumer.committed(Set.of(orders0)).get(orders0);
            assertNotNull(committed);
            assertEquals(4, committed.offset(), "All 4 messages (the malformed one included) must be passed");
        }

        // 3. Read engine-events from the beginning (as the Python surveillance side does)
        List<ConsumerRecord<String, String>> events = readAll(bootstrap);

        assertEquals(List.of("OrderAccepted", "OrderRested", "OrderAccepted", "TradeExecuted", "OrderCancelled"),
                events.stream().map(r -> r.value().replaceAll(".*\"type\":\"(\\w+)\".*", "$1")).toList());
        assertTrue(events.stream().allMatch(r -> SYM.equals(r.key())), "Key = symbol");
        assertTrue(events.get(3).value().contains("\"price\":10000000,"), "The price must be written as an integer");
        assertTrue(events.get(4).value().contains("\"cancelledQuantity\":6"));
        assertTrue(events.get(4).value().contains("\"timestamp\":3000"));
    }

    /** Reads engine-events from the beginning. Stops after 2 s of silence once events have started arriving (so extra events are caught too). */
    private static List<ConsumerRecord<String, String>> readAll(String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-reader");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        try (var reader = new KafkaConsumer<String, String>(props)) {
            reader.subscribe(List.of(Topics.ENGINE_EVENTS));
            long deadline = System.currentTimeMillis() + 30_000;
            long lastArrival = 0;
            while (System.currentTimeMillis() < deadline) {
                var batch = reader.poll(Duration.ofMillis(200));
                batch.forEach(out::add);
                if (!batch.isEmpty()) {
                    lastArrival = System.currentTimeMillis();
                } else if (lastArrival > 0 && System.currentTimeMillis() - lastArrival > 2_000) {
                    break;
                }
            }
        }
        return out;
    }
}
