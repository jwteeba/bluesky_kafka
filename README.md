# Bluesky live stream

Java 21 / Spring Boot ingests public `app.bsky.feed.post` commits from the unauthenticated Jetstream live tail into local Kafka. Kafka consumers materialize the stream in ClickHouse and OpenSearch and power a polling Vaadin dashboard.

# Tech Stack:
| Service | Responsibility |
|---|---|
| Bluesky Jetstream | Streams public post events |
| Spring Boot | Receives, validates and publishes events |
| Kafka | Durable event distribution and checkpointing |
| ClickHouse | Stores posts for analytical queries |
| OpenSearch | Indexes posts for text search |
| Actuator | Exposes application health and metrics |
| Vaadin | Displays live posts, activity and pipeline health |


# Bluesky live Activity Dashboard

![](images/bluesky_analytics.png)

## 1. Start ingestion

Install Docker with Compose, then run:

```sh
docker compose up -d --build
docker compose logs -f stream
```

Kafka is available at `localhost:19092` (override with `KAFKA_HOST_PORT`); the app is at `http://localhost:8080`. The broker uses the GraalVM native image, which Apache marks experimental and intended for local development. The application container builds with Java 21, so a host JDK and Maven are not required.

Inspect messages with:

```sh
docker run --rm --network bluesky_kafka_default apache/kafka:4.2.2 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic bluesky.posts --from-beginning
```

Actuator endpoints: `/actuator/health`, `/actuator/metrics`, and individual metrics such as `/actuator/metrics/bluesky.kafka.delivery`. The health indicator reports the WebSocket connection state. Kafka send failures trigger reconnection and replay.

## 2. Enable storage and search

```sh
ANALYTICS_ENABLED=true docker compose --profile analytics up -d --build
```

Open `http://localhost:8080/` for the live dashboard and text search. ClickHouse is exposed on `localhost:8123` and OpenSearch on `localhost:9200`. The two Kafka consumer groups independently replay from the topic, so enabling analytics later also processes retained records. The dashboard refreshes every five seconds; search visibility also depends on OpenSearch refresh.

Query current posts in ClickHouse:

```sh
docker compose exec clickhouse clickhouse-client --user bluesky --password bluesky-local --query 'SELECT uri, text, event_time FROM bluesky.posts FINAL WHERE deleted = 0 ORDER BY event_time DESC LIMIT 20'
```

## Design and delivery

* `JetstreamConnectionManager` reconnects with capped exponential backoff and jitter. It requests all post commits, including creates, updates and deletes, without DID filters.
* `JetstreamEventHandler` validates the v2 JSON envelope and normalizes each record to an AT URI, operation, cursor, timestamp and record.
* `KafkaPublisher` bounds outstanding events and batches up to 100 events over 25 ms. `KafkaBatchWriter` writes the posts and the last cursor to Kafka in one transaction. A compacted checkpoint topic stores the committed position. Consumers use `read_committed` isolation.
* On reconnect, the producer resolves any unfinished transaction before reading the checkpoint. The publisher skips inclusive replays and shares the result of an already pending cursor. This protects committed Kafka output from repeated cursors for a single source and stable transaction ID. A lost commit response is resolved by reading Kafka again.
* `CursorRepository` reads the old local checkpoint when the Kafka checkpoint topic is empty. Migration can retain duplicates from the old producer's crash window. Once a Kafka checkpoint exists, it is authoritative. Keep the checkpoint topic and transaction prefix stable across restarts.
* ClickHouse uses `ReplacingMergeTree(version)` keyed by URI; use `FINAL` for current state before background merges finish. OpenSearch uses the cursor as an external version and retains delete tombstones to prevent older replays from resurrecting posts. Each sink retries failed batches before committing offsets. Consumers may repeat writes after a crash.
* `MetricsService` records received events, deliveries, duplicate skips, latency, failures and reconnects. The dashboard shows rates, checkpoint age and consumer lag. `ConsumerLagService` samples committed Kafka offsets every 15 seconds. Lag is an offset distance and can include transaction markers.

## Recovery and monitoring

`CursorMonitor` flags a possible gap when a resume uses a checkpoint older than `GAP_THRESHOLD` (default `PT5M`), a resume is rejected, or the stream moves backwards. Filtered Jetstream sequences can legitimately jump. A stale checkpoint is a warning about possible loss, and cannot establish which posts were missed. Warnings remain visible until acknowledged or the application restarts.

The dashboard health panel is available even when analytics is disabled. `/api/health` returns the same data as JSON. `/actuator/metrics` exposes the individual Micrometer metrics. Consumer lag is unknown until each group has committed offsets or while Kafka is unavailable.

## Recovery tests

With Java 21 and Maven, run `mvn test` for the unit tests. Docker builds also run these tests. The tests cover replay, failed transactions, a lost commit response, sequence jumps and gap warnings.

To include the Kafka integration test, start the local broker and run `KAFKA_INTEGRATION_BOOTSTRAP=localhost:19092 mvn test`. The test creates uniquely named temporary topics and removes them afterward. It checks that aborted posts and checkpoints are invisible to `read_committed` consumers. The integration test is skipped when the environment variable is unset.

The live tail starts at the current tip on first launch. It does not backfill all historical posts. Jetstream replay on reconnect is bounded by the public instance's lookback; an outage beyond it can create a gap. Public endpoints can also be unavailable. For historical backfill or stronger completeness guarantees, plan a separate replay or self-hosted Jetstream deployment. This pipeline collects public post records, not every AT Protocol record or cryptographic proof. Account-level events are not subscribed to, so account-wide removals are not reflected unless corresponding post deletes arrive.

Keep the checkpoint paired with the same Jetstream endpoint and subscription. Changing either requires a new topic and handling of existing sink versions. Run one ingestion instance per transaction prefix. A second instance with the same prefix can fence the first. Kafka retention limits how far downstream consumers can recover. The single broker has no replica redundancy.

## Configuration

Environment variables include `KAFKA_BOOTSTRAP`, `JETSTREAM_ENDPOINT` (v2 WebSocket endpoint without query), `CURSOR_FILE` (legacy migration only), `POST_TOPIC`, `MAX_IN_FLIGHT`, `TRANSACTION_PREFIX`, `GAP_THRESHOLD`, `ANALYTICS_ENABLED`, `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, and `OPENSEARCH_URL`. Compose supplies container addresses and defaults to the local ClickHouse user `bluesky` with password `bluesky-local`. For running the jar on the host, start Kafka with `docker compose up -d kafka`, build with Java 21 and Maven using `mvn package`, then run `java -jar target/streaming-1.0.0.jar`.

`docker compose down` stops the stack while retaining volumes. Volume removal deletes the local stream data and checkpoint.

References: [Jetstream protocol](https://bsky.network/docs/jetstream/) and [Kafka Docker images](https://kafka.apache.org/42/getting-started/docker/).
