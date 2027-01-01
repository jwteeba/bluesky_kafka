package com.jwteeba.bluesky_kafka;

public record Checkpoint(long cursor, String eventTime) {
    public static Checkpoint empty() {
        return new Checkpoint(0, "");
    }

    public static Checkpoint of(PostEvent event) {
        return new Checkpoint(event.cursor(), event.eventTime());
    }
}
