package com.jwteeba.bluesky_kafka;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class JetstreamConnectionManager implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(JetstreamConnectionManager.class);
    private final JetstreamEventHandler handler;
    private final KafkaPublisher publisher;
    private final CursorMonitor monitor;
    private final MetricsService metrics;
    private final String endpoint;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
    private final AtomicBoolean running = new AtomicBoolean();
    private volatile boolean connected;
    private volatile WebSocket socket;
    private Thread worker;

    public JetstreamConnectionManager(JetstreamEventHandler handler, KafkaPublisher publisher,
            CursorMonitor monitor, MetricsService metrics, @Value("${stream.endpoint}") String endpoint) {
        this.handler = handler;
        this.publisher = publisher;
        this.monitor = monitor;
        this.metrics = metrics;
        this.endpoint = endpoint;
    }

    @Override
    public void start() {
        if (running.compareAndSet(false, true))
            worker = Thread.startVirtualThread(this::run);
    }

    private void run() {
        int delay = 1;
        while (running.get()) {
            CompletableFuture<Void> closed = new CompletableFuture<>();
            long cursor = 0;
            try {
                Checkpoint checkpoint = publisher.begin();
                cursor = checkpoint.cursor();
                monitor.onResume(checkpoint);
                String url = endpoint + "?collections=app.bsky.feed.post&kinds=commit"
                        + (cursor == 0 ? "" : "&cursor=" + cursor);
                WebSocket.Listener listener = new WebSocket.Listener() {
                    private final StringBuilder frame = new StringBuilder();

                    @Override
                    public void onOpen(WebSocket ws) {
                        ws.request(1);
                    }

                    @Override
                    public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                        long observed = 0;
                        try {
                            if (frame.length() + data.length() > 2_000_000)
                                throw new IllegalArgumentException("Frame too large");
                            frame.append(data);
                            if (last) {
                                PostEvent event = handler.parse(frame.toString());
                                observed = event.cursor();
                                frame.setLength(0);
                                metrics.received();
                                publisher.publish(event).whenComplete((v, error) -> {
                                    if (error != null) {
                                        closed.completeExceptionally(error);
                                        ws.abort();
                                    }
                                });
                            }
                            ws.request(1);
                        } catch (Exception e) {
                            if (e instanceof KafkaPublisher.CursorRegressionException)
                                monitor.cursorRegression(observed);
                            closed.completeExceptionally(e);
                            ws.abort();
                        }
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
                        closed.complete(null);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void onError(WebSocket ws, Throwable error) {
                        closed.completeExceptionally(error);
                    }
                };
                socket = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(15))
                        .subprotocols("xrpc.v1.json").buildAsync(URI.create(url), listener).get(20, TimeUnit.SECONDS);
                connected = true;
                if (!running.get()) {
                    socket.abort();
                    closed.complete(null);
                }
                closed.get();
                delay = 1;
            } catch (Exception e) {
                for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                    if (cause instanceof WebSocketHandshakeException handshake &&
                            (handshake.getResponse().statusCode() == 400
                                    || handshake.getResponse().statusCode() == 410))
                        monitor.resumeRejected(cursor);
                }
                if (running.get()) {
                    metrics.failure();
                    log.warn("Jetstream session ended: {}", e.toString());
                }
            } finally {
                connected = false;
                WebSocket ws = socket;
                if (ws != null)
                    ws.abort();
                socket = null;
                try {
                    publisher.finish();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.error("Checkpoint flush failed", e);
                }
            }
            if (running.get()) {
                metrics.reconnect();
                try {
                    Thread.sleep(Duration.ofMillis(delay * 1000L + ThreadLocalRandom.current().nextInt(500)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                delay = Math.min(30, delay * 2);
            }
        }
    }

    @Override
    public void stop() {
        running.set(false);
        WebSocket ws = socket;
        if (ws != null)
            ws.abort();
        // Abort may not invoke onError on every WebSocket implementation.
        Thread t = worker;
        if (t != null)
            t.interrupt();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    public boolean isConnected() {
        return connected;
    }
}
