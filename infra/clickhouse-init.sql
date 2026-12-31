CREATE DATABASE IF NOT EXISTS bluesky;
CREATE TABLE IF NOT EXISTS bluesky.posts (
    uri String,
    did String,
    rkey String,
    operation LowCardinality(String),
    version UInt64,
    event_time String,
    text String,
    deleted UInt8,
    record_json String
) ENGINE = ReplacingMergeTree(version) ORDER BY uri;
