package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaPublisher {
    private static class Entry {
        final long cursor;
        boolean done, ok;

        Entry(long cursor) {
            this.cursor = cursor;
        }
    }

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final CursorRepository cursors;
    private final MetricsService metrics;
    private final String topic;
    private final int capacity;
    private final ArrayDeque<Entry> pending = new ArrayDeque<>();
    private boolean failed;
    private long acknowledged, saved, lastAccepted, lastSaveTime;

    public KafkaPublisher(KafkaTemplate<String, String> kafka, ObjectMapper json, CursorRepository cursors,
            MetricsService metrics, @Value("${stream.topic}") String topic,
            @Value("${stream.max-in-flight}") int capacity) {
        if (capacity < 1)
            throw new IllegalArgumentException("max-in-flight must be positive");
        this.kafka = kafka;
        this.json = json;
        this.cursors = cursors;
        this.metrics = metrics;
        this.topic = topic;
        this.capacity = capacity;
    }

    public synchronized void begin(long cursor) {
        if (!pending.isEmpty())
            throw new IllegalStateException("Previous session still pending");
        acknowledged = saved = lastAccepted = cursor;
        failed = false;
        lastSaveTime = System.nanoTime();
    }

    public synchronized CompletableFuture<Void> publish(PostEvent event) throws Exception {
        while (pending.size() >= capacity && !failed)
            wait();
        if (failed)
            throw new IllegalStateException("Publisher session failed");
        if (event.cursor() <= lastAccepted)
            throw new IllegalArgumentException("Non-increasing cursor");
        String value = json.writeValueAsString(event);
        Entry entry = new Entry(event.cursor());
        pending.add(entry);
        lastAccepted = event.cursor();
        long started = System.nanoTime();
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            kafka.send(topic, event.uri(), value).whenComplete((metadata, error) -> {
                synchronized (KafkaPublisher.this) {
                    entry.done = true;
                    entry.ok = error == null;
                    if (error != null) {
                        failed = true;
                        metrics.failure();
                    } else
                        metrics.delivered(System.nanoTime() - started);
                    try {
                        advance(false);
                        if (error == null && !failed)
                            result.complete(null);
                        else
                            result.completeExceptionally(
                                    error != null ? error : new IllegalStateException("Session failed"));
                    } catch (Exception e) {
                        failed = true;
                        result.completeExceptionally(e);
                    } finally {
                        KafkaPublisher.this.notifyAll();
                    }
                }
            });
        } catch (Exception e) {
            entry.done = true;
            entry.ok = false;
            failed = true;
            advance(false);
            notifyAll();
            throw e;
        }
        return result;
    }

    // Only the contiguous acknowledged prefix is eligible for a checkpoint.
    private void advance(boolean flush) throws Exception {
        while (!pending.isEmpty() && pending.peek().done) {
            Entry head = pending.remove();
            if (!head.ok)
                failed = true;
            if (!failed)
                acknowledged = head.cursor;
        }
        long now = System.nanoTime();
        if (acknowledged > saved && (flush || now - lastSaveTime >= 1_000_000_000L)) {
            try {
                cursors.save(acknowledged);
                saved = acknowledged;
                lastSaveTime = now;
            } catch (Exception e) {
                failed = true;
                throw e;
            }
        }
    }

    public synchronized void finish() throws Exception {
        while (!pending.isEmpty())
            wait();
        advance(true);
    }
}
