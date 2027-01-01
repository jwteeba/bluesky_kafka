package com.jwteeba.bluesky_kafka;

import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "stream.analytics", havingValue = "true")
public class OpenSearchConsumer {
    private final ObjectMapper json;
    private final HttpSinkClient http;
    private final String url;
    private boolean initialized;

    public OpenSearchConsumer(ObjectMapper json, HttpSinkClient http, @Value("${stream.opensearch}") String url) {
        this.json = json;
        this.http = http;
        this.url = url;
    }

    private synchronized void initialize() throws Exception {
        if (initialized)
            return;
        String mapping = """
                {"mappings":{"properties":{"uri":{"type":"keyword"},"did":{"type":"keyword"},
                "eventTime":{"type":"date"},"text":{"type":"text"},"deleted":{"type":"boolean"},
                "cursor":{"type":"long"},"record":{"type":"object","enabled":false}}}}
                """;
        var response = http.send("PUT", url + "/bluesky-posts", "application/json", mapping);
        if (!(response.statusCode() == 400 && response.body().contains("resource_already_exists_exception")))
            HttpSinkClient.requireSuccess(response);
        initialized = true;
    }

    @KafkaListener(topics = "${stream.topic}", groupId = "bluesky-opensearch")
    public void consume(List<String> messages) throws Exception {
        initialize();
        StringBuilder bulk = new StringBuilder();
        for (String message : messages) {
            PostEvent p = json.readValue(message, PostEvent.class);
            // Keep tombstones so late replays cannot resurrect deleted posts.
            bulk.append(json.writeValueAsString(Map.of("index", Map.of("_index", "bluesky-posts", "_id", p.uri(),
                    "version", p.cursor(), "version_type", "external_gte")))).append('\n');
            var doc = json.valueToTree(p);
            var object = (tools.jackson.databind.node.ObjectNode) doc;
            object.put("deleted", p.operation().equals("delete"));
            bulk.append(json.writeValueAsString(object)).append('\n');
        }
        JsonNode response = json.readTree(HttpSinkClient
                .requireSuccess(http.send("POST", url + "/_bulk", "application/x-ndjson", bulk.toString())));
        if (response.path("errors").asBoolean()) {
            // Older versions can be rejected after a newer version was already indexed.
            for (JsonNode item : response.path("items")) {
                int status = item.path("index").path("status").asInt();
                if (status >= 300 && status != 409)
                    throw new IllegalStateException("Bulk indexing failed: " + item);
            }
        }
    }
}
