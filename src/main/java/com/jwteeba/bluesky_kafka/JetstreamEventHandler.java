package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class JetstreamEventHandler {
    private final ObjectMapper json;

    public JetstreamEventHandler(ObjectMapper json) {
        this.json = json;
    }

    public PostEvent parse(String frame) throws Exception {
        JsonNode root = json.readTree(frame);
        JsonNode p = root.path("payload");
        if (!p.path("$type").asText().equals("network.bsky.jetstream.subscribeEvents#commit"))
            throw new IllegalArgumentException("Unexpected Jetstream event type");
        if (!p.path("collection").asText().equals("app.bsky.feed.post"))
            throw new IllegalArgumentException("Unexpected collection");
        String did = p.path("did").asText(), rkey = p.path("rkey").asText();
        String op = p.path("operation").asText();
        if (did.isBlank() || rkey.isBlank() || !(op.equals("create") || op.equals("update") || op.equals("delete")))
            throw new IllegalArgumentException("Invalid post identity or operation");
        // Use the server's resumable cursor when present; seq is the v2 fallback.
        JsonNode cursor = root.has("cursor") ? root.get("cursor") : p.get("seq");
        if (cursor == null || !cursor.canConvertToLong() || cursor.longValue() <= 0)
            throw new IllegalArgumentException("Missing numeric cursor");
        JsonNode record = p.path("record");
        if (!op.equals("delete") && !record.isObject())
            throw new IllegalArgumentException("Missing post record");
        String time = p.path("time").asText();
        if (time.isBlank())
            throw new IllegalArgumentException("Missing event time");
        return new PostEvent("at://" + did + "/app.bsky.feed.post/" + rkey, did, rkey, op,
                cursor.longValue(), time, p.path("cid").asText(""), record.path("text").asText(""),
                record.isMissingNode() ? null : record);
    }
}
