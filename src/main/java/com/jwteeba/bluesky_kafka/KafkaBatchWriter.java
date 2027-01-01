package com.jwteeba.bluesky_kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import tools.jackson.databind.ObjectMapper;

@Service
public class KafkaBatchWriter implements BatchWriter {
    private final KafkaTemplate<String, String> kafka;
    private final ConsumerFactory<String, String> consumers;
    private final ObjectMapper json;
    private final CursorRepository legacy;
    private final String topic, checkpointTopic, source;

    public KafkaBatchWriter(KafkaTemplate<String, String> kafka, ConsumerFactory<String, String> consumers,
            ObjectMapper json, CursorRepository legacy, @Value("${stream.topic}") String topic,
            @Value("${stream.endpoint}") String endpoint) {
        this.kafka = kafka;
        this.consumers = consumers;
        this.json = json;
        this.legacy = legacy;
        this.topic = topic;
        this.checkpointTopic = topic + ".checkpoints";
        this.source = endpoint + "?collections=app.bsky.feed.post&kinds=commit";
    }

    @Override
    public Checkpoint recover() throws Exception {
        // Initialize the stable transactional producer first to resolve any prior
        // unfinished transaction.
        kafka.executeInTransaction(operations -> null);
        TopicPartition partition = new TopicPartition(checkpointTopic, 0);
        Checkpoint found = null;
        boolean otherSource = false;
        // Read only committed transactions, including when the previous commit response
        // was lost.
        try (var consumer = consumers.createConsumer("bluesky-checkpoint-reader")) {
            consumer.assign(List.of(partition));
            long end = consumer.endOffsets(List.of(partition), Duration.ofSeconds(15)).get(partition);
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (consumer.position(partition) < end) {
                if (System.nanoTime() > deadline)
                    throw new IllegalStateException("Checkpoint read timed out");
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.offset() < end && record.value() != null) {
                        if (source.equals(record.key()))
                            found = json.readValue(record.value(), Checkpoint.class);
                        else
                            otherSource = true;
                    }
                }
            }
        }
        if (found != null) {
            if (found.cursor() <= 0)
                throw new IllegalStateException("Invalid Kafka checkpoint");
            return found;
        }
        if (otherSource)
            throw new IllegalStateException("Checkpoint topic belongs to a different Jetstream source");
        long cursor = legacy.load();
        return cursor == 0 ? Checkpoint.empty() : new Checkpoint(cursor, "");
    }

    @Override
    public void write(List<PostEvent> events, Checkpoint checkpoint) throws Exception {
        List<String> values = new ArrayList<>(events.size());
        for (PostEvent event : events)
            values.add(json.writeValueAsString(event));
        String position = json.writeValueAsString(checkpoint);
        kafka.executeInTransaction(operations -> {
            var sends = new ArrayList<java.util.concurrent.CompletableFuture<?>>();
            for (int i = 0; i < events.size(); i++)
                sends.add(operations.send(topic, events.get(i).uri(), values.get(i)));
            java.util.concurrent.CompletableFuture.allOf(sends.toArray(java.util.concurrent.CompletableFuture[]::new))
                    .join();
            operations.send(checkpointTopic, 0, source, position).join();
            return null;
        });
    }
}
