package com.jwteeba.bluesky_kafka;

import io.micrometer.core.instrument.*;
import org.springframework.stereotype.Service;

@Service
public class MetricsService {
    private final Counter received, delivered, failures, reconnects;
    private final Timer latency;

    public MetricsService(MeterRegistry registry) {
        received = registry.counter("bluesky.events.received");
        delivered = registry.counter("bluesky.kafka.delivered");
        failures = registry.counter("bluesky.ingestion.failures");
        reconnects = registry.counter("bluesky.jetstream.reconnects");
        latency = registry.timer("bluesky.kafka.delivery");
    }

    public void received() {
        received.increment();
    }

    public void delivered(long nanos) {
        delivered.increment();
        latency.record(nanos, java.util.concurrent.TimeUnit.NANOSECONDS);
    }

    public void failure() {
        failures.increment();
    }

    public void reconnect() {
        reconnects.increment();
    }
}
