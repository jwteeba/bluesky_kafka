package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaadin.flow.component.AttachEvent;
import com.vaadin.flow.component.UI;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.H1;
import com.vaadin.flow.component.html.Paragraph;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.orderedlayout.HorizontalLayout;
import com.vaadin.flow.component.orderedlayout.VerticalLayout;
import com.vaadin.flow.component.textfield.TextField;
import com.vaadin.flow.router.Route;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

@Route("")
public class DashboardView extends VerticalLayout {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss")
            .withZone(ZoneId.systemDefault());

    private final DashboardController api;
    private final ObjectMapper json;

    private final TextField searchField = new TextField();
    private final Div chart = new Div();
    private final Span status = new Span();
    private final VerticalLayout posts = new VerticalLayout();

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> task;
    private volatile boolean busy = false;

    public DashboardView(DashboardController api, ObjectMapper json) {
        this.api = api;
        this.json = json;

        setPadding(true);
        setMaxWidth("1000px");
        getStyle().set("margin", "0 auto");

        Button searchBtn = new Button("Search", e -> refresh());
        searchField.setPlaceholder("Search post text");
        searchField.setWidth("min(65%, 420px)");
        HorizontalLayout searchBar = new HorizontalLayout(searchField, searchBtn);

        chart.setHeight("120px");
        chart.getStyle().set("display", "flex").set("align-items", "end").set("gap", "5px");
        Div chartCard = new Div(new Span("Posts per minute"), chart);
        chartCard.getStyle().set("background", "#1c293b").set("border-radius", "12px").set("padding", "18px");

        posts.setPadding(false);
        posts.setSpacing(true);

        add(new H1("Bluesky live activity"),
                new Paragraph("Recent indexed posts and activity over the last 15 minutes"),
                searchBar, chartCard, status, posts);
    }

    @Override
    protected void onAttach(AttachEvent e) {
        UI ui = e.getUI();
        task = scheduler.scheduleAtFixedRate(() -> ui.access(this::refresh), 0, 5, TimeUnit.SECONDS);
        ui.addDetachListener(d -> task.cancel(false));
    }

    private void refresh() {
        if (busy)
            return;
        busy = true;
        try {
            var response = api.posts(searchField.getValue());
            if (!response.getStatusCode().is2xxSuccessful()) {
                JsonNode err = (JsonNode) response.getBody();
                status.setText(err != null ? err.path("error").asText("Error") : "Error");
                return;
            }
            JsonNode data = (JsonNode) response.getBody();
            renderChart(data.path("aggregations").path("activity").path("buckets"));
            renderPosts(data.path("hits").path("hits"));
            status.setText("Live · refreshed " + FMT.format(Instant.now()));
        } catch (Exception ex) {
            status.setText(ex.getMessage());
        } finally {
            busy = false;
        }
    }

    private void renderChart(JsonNode buckets) {
        long cutoff = System.currentTimeMillis() - 16 * 60_000L;
        long max = 1;
        for (JsonNode b : buckets)
            if (b.path("key").asLong() >= cutoff)
                max = Math.max(max, b.path("doc_count").asLong());

        chart.removeAll();
        for (JsonNode b : buckets) {
            if (b.path("key").asLong() < cutoff)
                continue;
            double pct = 100.0 * b.path("doc_count").asLong() / max;
            Div bar = new Div();
            bar.getStyle()
                    .set("flex", "1")
                    .set("background", "#52aaff")
                    .set("border-radius", "4px 4px 0 0")
                    .set("min-height", "2px")
                    .set("height", pct + "%");
            String time = FMT.format(Instant.ofEpochMilli(b.path("key").asLong()));
            bar.setTitle(time + ": " + b.path("doc_count").asLong());
            chart.add(bar);
        }
    }

    private void renderPosts(JsonNode hits) {
        posts.removeAll();
        for (JsonNode hit : hits) {
            JsonNode p = hit.path("_source");
            String time = FMT.format(Instant.parse(p.path("eventTime").asText()));
            Span meta = new Span(p.path("did").asText() + " · " + time);
            meta.getStyle().set("color", "#a9b8cb").set("font-size", "0.85em");
            Div body = new Div(new Span(p.path("text").asText()));
            Div card = new Div(meta, body);
            card.getStyle()
                    .set("background", "#1c293b")
                    .set("border-radius", "12px")
                    .set("padding", "18px")
                    .set("white-space", "pre-wrap")
                    .set("overflow-wrap", "anywhere");
            posts.add(card);
        }
    }
}
