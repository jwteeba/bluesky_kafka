package com.jwteeba.bluesky_kafka;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Service
public class KafkaPublisher {
    private record Submission(PostEvent event, long started, CompletableFuture<Void> result) {
    }

    private final BatchWriter writer;
    private final MetricsService metrics;
    private final int capacity;
    private final ArrayDeque<Submission> queue = new ArrayDeque<>();
    private final Map<Long, CompletableFuture<Void>> pendingResults = new HashMap<>();
    private Checkpoint committed = Checkpoint.empty();
    private long lastAccepted;
    private int outstanding;
    private boolean failed, stopping;
    private Thread worker;

    public KafkaPublisher(BatchWriter writer, MetricsService metrics, @Value("${stream.max-in-flight}") int capacity) {
        if (capacity < 1)
            throw new IllegalArgumentException("max-in-flight must be positive");
        this.writer = writer;
        this.metrics = metrics;
        this.capacity = capacity;
    }

    @PostConstruct
    public synchronized void start() {
        if (worker == null)
            worker = Thread.startVirtualThread(this::run);
    }

    public synchronized Checkpoint begin() throws Exception {
        if (outstanding != 0 || stopping)
            throw new IllegalStateException("Publisher is not idle");
        committed = writer.recover();
        lastAccepted = committed.cursor();
        failed = false;
        metrics.checkpoint(committed);
        return committed;
    }

    public synchronized CompletableFuture<Void> publish(PostEvent event) throws InterruptedException {
        while (outstanding >= capacity && !failed && !stopping)
            wait();
        if (failed || stopping)
            throw new IllegalStateException("Publisher unavailable");
        // The resume position is inclusive. Repeated cursors are already committed or
        // queued.
        if (event.cursor() <= committed.cursor()) {
            metrics.duplicate();
            return CompletableFuture.completedFuture(null);
        }
        if (pendingResults.containsKey(event.cursor())) {
            metrics.duplicate();
            return pendingResults.get(event.cursor());
        }
        if (event.cursor() < lastAccepted)
            throw new CursorRegressionException();
        lastAccepted = event.cursor();
        var result = new CompletableFuture<Void>();
        pendingResults.put(event.cursor(), result);
        queue.add(new Submission(event, System.nanoTime(), result));
        outstanding++;
        notifyAll();
        return result;
    }

    private void run() {
        while (true) {
            List<Submission> batch = new ArrayList<>();
            synchronized (this) {
                try {
                    while (queue.isEmpty() && !stopping)
                        wait();
                    if (queue.isEmpty() && stopping)
                        return;
                    batch.add(queue.remove());
                    long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(25);
                    while (batch.size() < Math.min(capacity, 100)) {
                        while (!queue.isEmpty() && batch.size() < Math.min(capacity, 100))
                            batch.add(queue.remove());
                        long remaining = until - System.nanoTime();
                        if (remaining <= 0 || stopping || batch.size() >= Math.min(capacity, 100))
                            break;
                        TimeUnit.NANOSECONDS.timedWait(this, remaining);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            Throwable error = null;
            Checkpoint next = Checkpoint.of(batch.getLast().event());
            try {
                writer.write(batch.stream().map(Submission::event).toList(), next);
            } catch (Exception e) {
                error = e;
            }
            synchronized (this) {
                if (error == null) {
                    committed = next;
                    metrics.checkpoint(next);
                    for (var s : batch)
                        metrics.delivered(System.nanoTime() - s.started());
                } else {
                    failed = true;
                    metrics.failure();
                    while (!queue.isEmpty())
                        batch.add(queue.remove());
                }
                outstanding -= batch.size();
                for (var s : batch)
                    pendingResults.remove(s.event().cursor());
                notifyAll();
            }
            for (var s : batch) {
                if (error == null)
                    s.result().complete(null);
                else
                    s.result().completeExceptionally(error);
            }
        }
    }

    public static class CursorRegressionException extends IllegalArgumentException {
        public CursorRegressionException() {
            super("Cursor moved backwards");
        }
    }

    public synchronized void finish() throws InterruptedException {
        while (outstanding != 0)
            wait();
    }

    @PreDestroy
    public void stop() {
        Thread t;
        synchronized (this) {
            stopping = true;
            notifyAll();
            t = worker;
        }
        if (t != null) {
            try {
                t.join(35000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
