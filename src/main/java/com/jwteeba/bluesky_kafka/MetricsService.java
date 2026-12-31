package com.jwteeba.bluesky_kafka;

import io.micrometer.core.instrument.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Service;

@Service
public class MetricsService {
    private final Counter received, delivered, failures, reconnects, duplicates;
    private final Timer latency;
    private final AtomicLong lastReceivedTime = new AtomicLong(System.currentTimeMillis());
    private final AtomicLong lastDeliveredTime = new AtomicLong(System.currentTimeMillis());
    private volatile double receivedRate, deliveredRate;
    private volatile long prevReceived, prevDelivered;

    public MetricsService(MeterRegistry registry) {
        received = registry.counter("bluesky.events.received");
        delivered = registry.counter("bluesky.kafka.delivered");
        failures = registry.counter("bluesky.ingestion.failures");
        reconnects = registry.counter("bluesky.jetstream.reconnects");
        duplicates = registry.counter("bluesky.events.duplicates");
        latency = registry.timer("bluesky.kafka.delivery");
    }

    public void received() {
        received.increment();
    }

    public void delivered(long nanos) {
        delivered.increment();
        latency.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void failure() {
        failures.increment();
    }

    public void reconnect() {
        reconnects.increment();
    }

    public void duplicate() {
        duplicates.increment();
    }

    public record Snapshot(double receivedPerSec, double deliveredPerSec, double meanDeliveryMs,
            long failures, long reconnects, long duplicates) {}

    public synchronized Snapshot snapshot() {
        long now = System.currentTimeMillis();
        long curReceived = (long) received.count();
        long curDelivered = (long) delivered.count();
        long elapsedMs = now - lastReceivedTime.get();
        if (elapsedMs >= 1000) {
            receivedRate = 1000.0 * (curReceived - prevReceived) / elapsedMs;
            deliveredRate = 1000.0 * (curDelivered - prevDelivered) / elapsedMs;
            prevReceived = curReceived;
            prevDelivered = curDelivered;
            lastReceivedTime.set(now);
        }
        double meanMs = latency.count() == 0 ? 0 : latency.mean(TimeUnit.MILLISECONDS);
        return new Snapshot(receivedRate, deliveredRate, meanMs,
                (long) failures.count(), (long) reconnects.count(), (long) duplicates.count());
    }
}
