package com.jwteeba.bluesky_kafka;

import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.MeterRegistry;

@Component
public class CursorMonitor {
    public record Status(boolean possibleGap, String reason, long cursor, String detectedAt) {
    }

    private final Clock clock;
    private final Duration threshold;
    private final MeterRegistry registry;
    private Status status = new Status(false, "", 0, "");
    private long lastStaleCursor = -1, lastRejectedCursor = -1;

    @Autowired
    public CursorMonitor(@Value("${stream.gap-threshold}") Duration threshold, MeterRegistry registry) {
        this(Clock.systemUTC(), threshold, registry);
    }

    CursorMonitor(Clock clock, Duration threshold, MeterRegistry registry) {
        if (threshold.isNegative() || threshold.isZero())
            throw new IllegalArgumentException("Gap threshold must be positive");
        this.clock = clock;
        this.threshold = threshold;
        this.registry = registry;
    }

    public synchronized void onResume(Checkpoint checkpoint) {
        long age = ageSeconds(checkpoint);
        if (age > threshold.toSeconds() && checkpoint.cursor() != lastStaleCursor) {
            lastStaleCursor = checkpoint.cursor();
            warn("stale_checkpoint", checkpoint.cursor());
        }
    }

    public long ageSeconds(Checkpoint checkpoint) {
        if (checkpoint == null || checkpoint.eventTime() == null || checkpoint.eventTime().isBlank())
            return -1;
        try {
            return Math.max(0, Duration.between(Instant.parse(checkpoint.eventTime()), clock.instant()).toSeconds());
        } catch (DateTimeException e) {
            return -1;
        }
    }

    public synchronized void resumeRejected(long cursor) {
        if (cursor > 0 && cursor != lastRejectedCursor) {
            lastRejectedCursor = cursor;
            warn("resume_rejected", cursor);
        }
    }

    public synchronized void cursorRegression(long cursor) {
        warn("cursor_regression", cursor);
    }

    private void warn(String reason, long cursor) {
        registry.counter("bluesky.cursor.possible.gaps", "reason", reason).increment();
        status = new Status(true, reason, cursor, clock.instant().toString());
    }

    public synchronized Status status() {
        return status;
    }

    public synchronized void acknowledge() {
        status = new Status(false, "", 0, "");
    }
}
