package com.jwteeba.bluesky_kafka;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class HttpSinkClient {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final String clickhouseAuth;

    public HttpSinkClient(@Value("${stream.clickhouse-user}") String user,
            @Value("${stream.clickhouse-password}") String password) {
        clickhouseAuth = "Basic "
                + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    public HttpResponse<String> send(String method, String url, String type, String body) throws Exception {
        return send(method, url, type, body, false);
    }

    public HttpResponse<String> send(String method, String url, String type, String body, boolean clickhouse)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                .header("Content-Type", type).method(method, HttpRequest.BodyPublishers.ofString(body));
        if (clickhouse)
            builder.header("Authorization", clickhouseAuth);
        HttpRequest request = builder.build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    public static String requireSuccess(HttpResponse<String> response) {
        if (response.statusCode() / 100 != 2)
            throw new IllegalStateException("Sink HTTP " + response.statusCode() + ": " + response.body());
        return response.body();
    }
}
