package com.jwteeba.bluesky_kafka;

import static org.junit.jupiter.api.Assertions.*;
import tools.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.*;

@EnabledIfEnvironmentVariable(named = "KAFKA_INTEGRATION_BOOTSTRAP", matches = ".+")
class KafkaTransactionRecoveryTest {
    @TempDir
    Path temporary;

    @Test
    void committedCheckpointSurvivesRestartAndAbortedWritesAreInvisible() throws Exception {
        String bootstrap = System.getenv("KAFKA_INTEGRATION_BOOTSTRAP");
        String topic = "recovery-test-" + UUID.randomUUID();
        String checkpoints = topic + ".checkpoints";
        Map<String, Object> producer = new HashMap<>();
        producer.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producer.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer.put(ProducerConfig.ACKS_CONFIG, "all");
        Map<String, Object> consumer = new HashMap<>();
        consumer.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumer.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumer.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        var factory = new DefaultKafkaProducerFactory<String, String>(producer);
        factory.setTransactionIdPrefix(topic + "-");
        factory.setTransactionIdSuffixStrategy(new DefaultTransactionIdSuffixStrategy(1));
        var template = new KafkaTemplate<String, String>(factory);
        var consumers = new DefaultKafkaConsumerFactory<String, String>(consumer);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1),
                    new NewTopic(checkpoints, 1, (short) 1).configs(Map.of("cleanup.policy", "compact"))))
                    .all().get(30, TimeUnit.SECONDS);
            try {
                var writer = new KafkaBatchWriter(template, consumers, new ObjectMapper(),
                        new CursorRepository(temporary.resolve("legacy").toString()), topic, "wss://test.invalid");
                assertEquals(0, writer.recover().cursor());
                var first = KafkaPublisherRecoveryTest.post(10);
                writer.write(List.of(first), Checkpoint.of(first));
                assertEquals(10, writer.recover().cursor());
                assertThrows(IllegalStateException.class, () -> template.executeInTransaction(ops -> {
                    ops.send(topic, "aborted", "aborted").join();
                    ops.send(checkpoints, 0, "wss://test.invalid?collections=app.bsky.feed.post&kinds=commit",
                            "{\"cursor\":999,\"eventTime\":\"\"}").join();
                    throw new IllegalStateException("Abort deliberately");
                }));
                assertEquals(10, writer.recover().cursor());
                var second = KafkaPublisherRecoveryTest.post(20);
                writer.write(List.of(second), Checkpoint.of(second));
                assertEquals(20, writer.recover().cursor());
                try (var reader = consumers.createConsumer("recovery-test-reader")) {
                    var partition = new TopicPartition(topic, 0);
                    reader.assign(List.of(partition));
                    reader.seekToBeginning(List.of(partition));
                    long end = reader.endOffsets(List.of(partition)).get(partition);
                    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                    List<String> keys = new ArrayList<>();
                    while (reader.position(partition) < end && System.nanoTime() < deadline)
                        reader.poll(Duration.ofMillis(500)).forEach(r -> keys.add(r.key()));
                    assertEquals(List.of(first.uri(), second.uri()), keys);
                }
            } finally {
                factory.destroy();
                admin.deleteTopics(List.of(topic, checkpoints)).all().get(30, TimeUnit.SECONDS);
            }
        }
    }
}
