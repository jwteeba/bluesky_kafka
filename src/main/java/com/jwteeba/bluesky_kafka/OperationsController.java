package com.jwteeba.bluesky_kafka;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OperationsController {
    public record Status(boolean connected, boolean analyticsEnabled, long checkpointAgeSeconds,
            MetricsService.Snapshot ingestion, CursorMonitor.Status cursor,
            ConsumerLagService.Snapshot lag) {
    }

    private final JetstreamConnectionManager connection;
    private final MetricsService metrics;
    private final CursorMonitor cursor;
    private final ConsumerLagService lag;
    private final boolean analytics;

    public OperationsController(JetstreamConnectionManager connection, MetricsService metrics, CursorMonitor cursor,
            ConsumerLagService lag, @Value("${stream.analytics}") boolean analytics) {
        this.connection = connection;
        this.metrics = metrics;
        this.cursor = cursor;
        this.lag = lag;
        this.analytics = analytics;
    }

    @GetMapping("/api/health")
    public Status status() {
        var snapshot = metrics.snapshot();
        return new Status(connection.isConnected(), analytics, cursor.ageSeconds(snapshot.checkpoint()), snapshot,
                cursor.status(), lag.snapshot());
    }

    @PostMapping("/api/health/gap/acknowledge")
    public CursorMonitor.Status acknowledge() {
        cursor.acknowledge();
        return cursor.status();
    }
}
