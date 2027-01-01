package com.jwteeba.bluesky_kafka;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class ConsumerLagService {
    public record Snapshot(Long clickhouse, Long opensearch, String sampledAt, boolean available) {
    }

    private final Admin admin;
    private final String topic;
    private final boolean analytics;
    private volatile Snapshot snapshot = new Snapshot(null, null, "", false);

    public ConsumerLagService(KafkaAdmin kafka, @Value("${stream.topic}") String topic,
            @Value("${stream.analytics}") boolean analytics) {
        this.admin = Admin.create(kafka.getConfigurationProperties());
        this.topic = topic;
        this.analytics = analytics;
    }

    @Scheduled(initialDelay = 10000, fixedDelay = 15000)
    public void sample() {
        if (!analytics)
            return;
        try {
            var description = admin.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
            Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
            description.partitions()
                    .forEach(p -> requests.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            var ends = admin.listOffsets(requests, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)).all().get(5,
                    TimeUnit.SECONDS);
            Long clickhouse = lag("bluesky-clickhouse", ends);
            Long opensearch = lag("bluesky-opensearch", ends);
            snapshot = new Snapshot(clickhouse, opensearch, Instant.now().toString(),
                    clickhouse != null && opensearch != null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            snapshot = new Snapshot(null, null, Instant.now().toString(), false);
        } catch (ExecutionException | TimeoutException e) {
            snapshot = new Snapshot(null, null, Instant.now().toString(), false);
        }
    }

    private Long lag(String group, Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends) {
        try {
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5,
                    TimeUnit.SECONDS);
            long total = 0;
            for (var entry : ends.entrySet()) {
                var committed = offsets.get(entry.getKey());
                if (committed == null || committed.offset() < 0)
                    return null;
                total += Math.max(0, entry.getValue().offset() - committed.offset());
            }
            return total;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException | TimeoutException e) {
            return null;
        }
    }

    public Snapshot snapshot() {
        return snapshot;
    }

    @jakarta.annotation.PreDestroy
    public void close() {
        admin.close(java.time.Duration.ofSeconds(2));
    }
}
