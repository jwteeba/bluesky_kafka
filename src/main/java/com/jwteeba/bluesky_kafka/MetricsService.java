package com.jwteeba.bluesky_kafka;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;

@Service
public class MetricsService {
    public record Snapshot(long received, long delivered, long duplicates, long failures, long reconnects,
            double receivedPerSecond, double deliveredPerSecond, double meanDeliveryMillis,
            Checkpoint checkpoint) {
    }

    private final Counter received, delivered, failures, reconnects, duplicates;
    private final Timer latency;
    private final AtomicReference<Checkpoint> checkpoint = new AtomicReference<>(Checkpoint.empty());
    private volatile double receivedRate, deliveredRate;
    private double previousReceived, previousDelivered;
    private long previousTime = System.nanoTime();

    private final MeterRegistry registry;

    public MetricsService(MeterRegistry registry) {
        this.registry = registry;
        received = registry.counter("bluesky.events.received");
        delivered = registry.counter("bluesky.kafka.delivered");
        failures = registry.counter("bluesky.ingestion.failures");
        reconnects = registry.counter("bluesky.jetstream.reconnects");
        duplicates = registry.counter("bluesky.events.duplicates");
        latency = registry.timer("bluesky.kafka.delivery");
    }

    @PostConstruct
    public void registerGauges() {
        Gauge.builder("bluesky.events.rate", this, m -> m.receivedRate).register(registry);
        Gauge.builder("bluesky.kafka.delivery.rate", this, m -> m.deliveredRate).register(registry);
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

    public void checkpoint(Checkpoint value) {
        checkpoint.set(value);
    }

    @Scheduled(initialDelay = 5000, fixedDelay = 5000)
    public synchronized void sampleRates() {
        long now = System.nanoTime();
        double seconds = (now - previousTime) / 1_000_000_000.0;
        if (seconds <= 0)
            return;
        receivedRate = (received.count() - previousReceived) / seconds;
        deliveredRate = (delivered.count() - previousDelivered) / seconds;
        previousReceived = received.count();
        previousDelivered = delivered.count();
        previousTime = now;
    }

    public Snapshot snapshot() {
        return new Snapshot((long) received.count(), (long) delivered.count(), (long) duplicates.count(),
                (long) failures.count(), (long) reconnects.count(), receivedRate, deliveredRate,
                latency.count() == 0 ? 0 : latency.mean(TimeUnit.MILLISECONDS), checkpoint.get());
    }
}
