CREATE DATABASE IF NOT EXISTS bluesky;
CREATE TABLE IF NOT EXISTS bluesky.posts (
    uri         String,
    did         LowCardinality(String),
    rkey        String,
    operation   LowCardinality(String),
    version     UInt64,
    event_time  DateTime64(3),
    text        String CODEC(ZSTD(1)),
    deleted     UInt8,
    record_json String CODEC(ZSTD(1))
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(event_time)
ORDER BY uri;
