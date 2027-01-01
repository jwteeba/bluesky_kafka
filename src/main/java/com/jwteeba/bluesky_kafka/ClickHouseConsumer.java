package com.jwteeba.bluesky_kafka;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(name = "stream.analytics", havingValue = "true")
public class ClickHouseConsumer {
    private final ObjectMapper json;
    private final HttpSinkClient http;
    private final String url;

    private static final DateTimeFormatter CH_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    public ClickHouseConsumer(ObjectMapper json, HttpSinkClient http, @Value("${stream.clickhouse}") String url) {
        this.json = json;
        this.http = http;
        this.url = url;
    }

    @KafkaListener(topics = "${stream.topic}", groupId = "bluesky-clickhouse")
    public void consume(List<String> messages) throws Exception {
        StringBuilder rows = new StringBuilder();
        for (String message : messages) {
            PostEvent p = json.readValue(message, PostEvent.class);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("uri", p.uri());
            row.put("did", p.did());
            row.put("rkey", p.rkey());
            row.put("operation", p.operation());
            row.put("version", p.cursor());
            row.put("event_time", Instant.parse(p.eventTime()).atOffset(ZoneOffset.UTC).format(CH_FMT));
            row.put("text", p.text());
            row.put("deleted", p.operation().equals("delete") ? 1 : 0);
            row.put("record_json", p.record() == null ? "" : p.record().toString());
            rows.append(json.writeValueAsString(row)).append('\n');
        }
        String query = URLEncoder.encode("INSERT INTO bluesky.posts FORMAT JSONEachRow", StandardCharsets.UTF_8);
        HttpSinkClient.requireSuccess(
                http.send("POST", url + "/?query=" + query, "application/x-ndjson", rows.toString(), true));
    }
}
