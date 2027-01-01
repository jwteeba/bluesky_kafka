package com.jwteeba.bluesky_kafka;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class CursorMonitorTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-01-01T00:10:00Z"), ZoneOffset.UTC);

    @Test
    void staleResumeRaisesOneWarningPerCursor() {
        var registry = new SimpleMeterRegistry();
        var monitor = new CursorMonitor(clock, Duration.ofMinutes(5), registry);
        var checkpoint = new Checkpoint(42, "2026-01-01T00:00:00Z");
        monitor.onResume(checkpoint);
        monitor.onResume(checkpoint);
        assertTrue(monitor.status().possibleGap());
        assertEquals(1, registry.counter("bluesky.cursor.possible.gaps", "reason", "stale_checkpoint").count());
    }

    @Test
    void freshAndMissingCheckpointsDoNotRaiseWarnings() {
        var monitor = new CursorMonitor(clock, Duration.ofMinutes(5), new SimpleMeterRegistry());
        monitor.onResume(Checkpoint.empty());
        monitor.onResume(new Checkpoint(5, "2026-01-01T00:09:50Z"));
        assertFalse(monitor.status().possibleGap());
    }

    @Test
    void rejectedResumeIsVisible() {
        var monitor = new CursorMonitor(clock, Duration.ofMinutes(5), new SimpleMeterRegistry());
        monitor.resumeRejected(42);
        assertTrue(monitor.status().possibleGap());
        assertEquals("resume_rejected", monitor.status().reason());
    }
}
