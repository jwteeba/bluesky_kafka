package com.jwteeba.bluesky_kafka;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@RestController
public class DashboardController {
    private final HttpSinkClient http;
    private final ObjectMapper json;
    private final MetricsService metrics;
    private final CursorRepository cursors;
    private final MeterRegistry registry;
    private final String url;
    private final boolean enabled;

    public DashboardController(HttpSinkClient http, ObjectMapper json, MetricsService metrics,
            CursorRepository cursors, MeterRegistry registry,
            @Value("${stream.opensearch}") String url, @Value("${stream.analytics}") boolean enabled) {
        this.http = http;
        this.json = json;
        this.metrics = metrics;
        this.cursors = cursors;
        this.registry = registry;
        this.url = url;
        this.enabled = enabled;
    }

    @GetMapping("/api/metrics")
    public ResponseEntity<JsonNode> metrics() {
        MetricsService.Snapshot s = metrics.snapshot();
        long chLag = consumerLag("bluesky-clickhouse");
        long osLag = consumerLag("bluesky-opensearch");
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("receivedPerSec", String.format("%.1f", s.receivedPerSecond()));
        m.put("deliveredPerSec", String.format("%.1f", s.deliveredPerSecond()));
        m.put("meanDeliveryMs", String.format("%.1f ms", s.meanDeliveryMillis()));
        m.put("checkpointAge", cursors.checkpointAgeSeconds() < 0 ? "n/a" : cursors.checkpointAgeSeconds() + "s");
        m.put("reconnects", s.reconnects());
        m.put("failures", s.failures());
        m.put("duplicates", s.duplicates());
        m.put("clickhouseLag", chLag < 0 ? "n/a" : chLag);
        m.put("opensearchLag", osLag < 0 ? "n/a" : osLag);
        return ResponseEntity.ok(json.valueToTree(m));
    }

    private long consumerLag(String groupId) {
        return registry.getMeters().stream()
                .filter(m -> m.getId().getName().equals("kafka.consumer.fetch.manager.records.lag")
                        && groupId.equals(m.getId().getTag("spring.id")))
                .mapToLong(m -> (long) m.measure().iterator().next().getValue())
                .sum();
    }

    @GetMapping("/api/posts")
    public ResponseEntity<JsonNode> posts(@RequestParam(defaultValue = "") String q) throws Exception {
        if (!enabled)
            return ResponseEntity.status(503).body(json.valueToTree(Map.of("error", "Enable analytics to view posts")));
        if (q.length() > 500)
            return ResponseEntity.badRequest().body(json.valueToTree(Map.of("error", "Query too long")));
        Object match = q.isBlank() ? Map.of("match_all", Map.of()) : Map.of("match", Map.of("text", q));
        Object query = Map.of("bool",
                Map.of("must", List.of(match), "filter", List.of(Map.of("term", Map.of("deleted", false)))));
        Object body = Map.of("size", 30, "query", query, "sort", List.of(Map.of("eventTime", "desc")),
                "aggs", Map.of("activity", Map.of("date_histogram", Map.of("field", "eventTime", "fixed_interval", "1m",
                        "min_doc_count", 0, "extended_bounds", Map.of("min", "now-15m", "max", "now"),
                        "hard_bounds", Map.of("min", "now-15m", "max", "now")),
                        "aggs", Map.of())));
        var response = http.send("POST", url + "/bluesky-posts/_search", "application/json",
                json.writeValueAsString(body));
        if (response.statusCode() == 404)
            return ResponseEntity.status(503).body(json.valueToTree(Map.of("error", "Waiting for the search index")));
        return ResponseEntity.ok(json.readTree(HttpSinkClient.requireSuccess(response)));
    }
}
