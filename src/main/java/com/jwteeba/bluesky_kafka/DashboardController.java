package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class DashboardController {
    private final HttpSinkClient http;
    private final ObjectMapper json;
    private final String url;
    private final boolean enabled;

    public DashboardController(HttpSinkClient http, ObjectMapper json, @Value("${stream.opensearch}") String url,
            @Value("${stream.analytics}") boolean enabled) {
        this.http = http;
        this.json = json;
        this.url = url;
        this.enabled = enabled;
    }

    @GetMapping("/api/posts")
    public ResponseEntity<?> posts(@RequestParam(defaultValue = "") String q) throws Exception {
        if (!enabled)
            return ResponseEntity.status(503).body(Map.of("error", "Enable analytics to view posts"));
        if (q.length() > 500)
            return ResponseEntity.badRequest().body(Map.of("error", "Query too long"));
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
            return ResponseEntity.status(503).body(Map.of("error", "Waiting for the search index"));
        return ResponseEntity.ok(json.readTree(HttpSinkClient.requireSuccess(response)));
    }
}
