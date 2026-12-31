package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.JsonNode;

public record PostEvent(String uri, String did, String rkey, String operation, long cursor,
        String eventTime, String cid, String text, JsonNode record) {
}
