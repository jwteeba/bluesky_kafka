package com.jwteeba.bluesky_kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class KafkaPublisherRecoveryTest {
    static class Store implements BatchWriter {
        Checkpoint checkpoint = Checkpoint.empty();
        final List<Long> committed = new ArrayList<>();
        boolean failBeforeCommit, failAfterCommit;
        CountDownLatch writing, release;

        public synchronized Checkpoint recover() {
            return checkpoint;
        }

        public synchronized void write(List<PostEvent> events, Checkpoint next) throws Exception {
            if (writing != null) {
                writing.countDown();
                if (!release.await(5, TimeUnit.SECONDS))
                    throw new TimeoutException("Test writer timed out");
            }
            if (failBeforeCommit)
                throw new Exception("Before commit");
            events.forEach(e -> committed.add(e.cursor()));
            checkpoint = next;
            if (failAfterCommit)
                throw new Exception("Commit response lost");
        }
    }

    Store store;
    KafkaPublisher publisher;

    @BeforeEach
    void start() {
        store = new Store();
        publisher = new KafkaPublisher(store, new MetricsService(new SimpleMeterRegistry()), 8);
        publisher.start();
    }

    @AfterEach
    void stop() {
        publisher.stop();
    }

    static PostEvent post(long cursor) {
        return new PostEvent("at://did:plc:a/app.bsky.feed.post/" + cursor, "did:plc:a", "" + cursor,
                "create", cursor, "2026-01-01T00:00:00Z", "", "hello", null);
    }

    @Test
    void replayAfterCommitDoesNotPublishAgain() throws Exception {
        publisher.begin();
        publisher.publish(post(10)).get(5, TimeUnit.SECONDS);
        publisher.finish();
        assertEquals(10, publisher.begin().cursor());
        publisher.publish(post(10)).get(5, TimeUnit.SECONDS);
        publisher.publish(post(20)).get(5, TimeUnit.SECONDS);
        publisher.finish();
        assertEquals(List.of(10L, 20L), store.committed);
    }

    @Test
    void failedTransactionDoesNotAdvanceCheckpoint() throws Exception {
        publisher.begin();
        store.failBeforeCommit = true;
        assertThrows(ExecutionException.class, () -> publisher.publish(post(10)).get(5, TimeUnit.SECONDS));
        publisher.finish();
        store.failBeforeCommit = false;
        assertEquals(0, publisher.begin().cursor());
        publisher.publish(post(10)).get(5, TimeUnit.SECONDS);
        assertEquals(List.of(10L), store.committed);
    }

    @Test
    void lostCommitResponseRecoversFromKafkaCheckpoint() throws Exception {
        publisher.begin();
        store.failAfterCommit = true;
        assertThrows(ExecutionException.class, () -> publisher.publish(post(10)).get(5, TimeUnit.SECONDS));
        publisher.finish();
        store.failAfterCommit = false;
        assertEquals(10, publisher.begin().cursor());
        publisher.publish(post(10)).get(5, TimeUnit.SECONDS);
        assertEquals(List.of(10L), store.committed);
    }

    @Test
    void filteredSequenceJumpsAreAccepted() throws Exception {
        publisher.begin();
        publisher.publish(post(10)).get(5, TimeUnit.SECONDS);
        publisher.publish(post(1000)).get(5, TimeUnit.SECONDS);
        assertEquals(List.of(10L, 1000L), store.committed);
    }

    @Test
    void pendingDuplicatesShareTheCommitAndRegressionFails() throws Exception {
        publisher.begin();
        store.writing = new CountDownLatch(1);
        store.release = new CountDownLatch(1);
        var first = publisher.publish(post(10));
        try {
            assertTrue(store.writing.await(5, TimeUnit.SECONDS));
            assertSame(first, publisher.publish(post(10)));
            var second = publisher.publish(post(20));
            assertThrows(KafkaPublisher.CursorRegressionException.class, () -> publisher.publish(post(15)));
            store.release.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(10L, 20L), store.committed);
        } finally {
            store.release.countDown();
        }
    }
}
