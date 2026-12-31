package com.jwteeba.bluesky_kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vaadin.flow.component.AttachEvent;
import com.vaadin.flow.component.UI;
import com.vaadin.flow.component.button.Button;
import com.vaadin.flow.component.html.Div;
import com.vaadin.flow.component.html.H1;
import com.vaadin.flow.component.html.H3;
import com.vaadin.flow.component.html.Paragraph;
import com.vaadin.flow.component.html.Span;
import com.vaadin.flow.component.orderedlayout.HorizontalLayout;
import com.vaadin.flow.component.orderedlayout.VerticalLayout;
import com.vaadin.flow.component.textfield.TextField;
import com.vaadin.flow.component.virtuallist.VirtualList;
import com.vaadin.flow.data.renderer.ComponentRenderer;
import com.vaadin.flow.router.Route;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

@Route("")
public class DashboardView extends VerticalLayout {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss")
            .withZone(ZoneId.systemDefault());
    private static final DateTimeFormatter STATUS_FMT = DateTimeFormatter.ofPattern("MMM dd, yyyy HH:mm:ss z")
            .withZone(ZoneId.systemDefault());

    private final DashboardController api;
    private final ObjectMapper json;

    private final Div metricsGrid = new Div();
    private final Span mReceived = new Span("-");
    private final Span mDelivered = new Span("-");
    private final Span mMeanDelivery = new Span("-");
    private final Span mCheckpoint = new Span("-");
    private final Span mReconnects = new Span("-");
    private final Span mFailures = new Span("-");
    private final Span mDuplicates = new Span("-");
    private final Span mChLag = new Span("-");
    private final Span mOsLag = new Span("-");

    private final TextField searchField = new TextField();
    private final Div chart = new Div();
    private final Span status = new Span();
    private final VirtualList<JsonNode> posts = new VirtualList<>();
    private final List<JsonNode> postItems = new ArrayList<>();

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> task;
    private volatile boolean busy = false;

    public DashboardView(DashboardController api, ObjectMapper json) {
        this.api = api;
        this.json = json;

        setPadding(true);
        setMaxWidth("1000px");
        getStyle().set("margin", "0 auto");

        metricsGrid.getStyle()
                .set("background", "#1c293b")
                .set("border-radius", "12px")
                .set("padding", "16px")
                .set("display", "grid")
                .set("grid-template-columns", "repeat(9, auto)")
                .set("gap", "24px")
                .set("margin-bottom", "8px");
        metricsGrid.add(
                metricCell("Received / sec", mReceived),
                metricCell("Delivered / sec", mDelivered),
                metricCell("Mean delivery", mMeanDelivery),
                metricCell("Checkpoint age", mCheckpoint),
                metricCell("Reconnects", mReconnects),
                metricCell("Failures", mFailures),
                metricCell("Duplicates skipped", mDuplicates),
                metricCell("ClickHouse lag", mChLag),
                metricCell("OpenSearch lag", mOsLag)
        );

        Button searchBtn = new Button("Search", e -> refresh());
        searchBtn.setWidth("150px");
        searchField.setPlaceholder("Search post text");
        searchField.setWidth("800px");
        HorizontalLayout searchBar = new HorizontalLayout(searchField, searchBtn);

        chart.setHeight("200px");
        chart.getStyle().set("display", "flex").set("align-items", "end").set("gap", "5px").set("overflow-x", "auto");
        Span chartLabel = new Span("Posts per minute");
        chartLabel.getStyle().set("color", "#a9b8cb").set("font-size", "0.85em");
        Div chartCard = new Div(chartLabel, chart);
        chartCard.getStyle().set("background", "#1c293b").set("border-radius", "12px").set("padding", "18px");

        posts.setHeight("600px");
        posts.setRenderer(new ComponentRenderer<>(this::renderPostCard));

        add(new H1("Bluesky live activity"),
                searchBar,
                new H3("Ingestion metrics"), metricsGrid,
                new Paragraph("Recent indexed posts and activity over the last 15 minutes"),
                chartCard, status, posts);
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
            renderMetrics();
            renderChart(data.path("aggregations").path("activity").path("buckets"));
            renderPosts(data.path("hits").path("hits"));
            status.setText("Live · refreshed " + STATUS_FMT.format(Instant.now()));
        } catch (Exception ex) {
            status.setText(ex.getMessage());
        } finally {
            busy = false;
        }
    }

    private void renderMetrics() {
        try {
            var r = api.metrics();
            if (!r.getStatusCode().is2xxSuccessful()) return;
            JsonNode m = (JsonNode) r.getBody();
            mReceived.setText(m.path("receivedPerSec").asText("-"));
            mDelivered.setText(m.path("deliveredPerSec").asText("-"));
            mMeanDelivery.setText(m.path("meanDeliveryMs").asText("-"));
            mCheckpoint.setText(m.path("checkpointAge").asText("-"));
            mReconnects.setText(m.path("reconnects").asText("-"));
            mFailures.setText(m.path("failures").asText("-"));
            mDuplicates.setText(m.path("duplicates").asText("-"));
            mChLag.setText(m.path("clickhouseLag").asText("-"));
            mOsLag.setText(m.path("opensearchLag").asText("-"));
        } catch (Exception ignored) {}
    }

    private Div metricCell(String label, Span value) {
        value.getStyle().set("font-size", "1.4em").set("font-weight", "600").set("color", "#52aaff");
        Span lbl = new Span(label);
        lbl.getStyle().set("font-size", "0.78em").set("color", "#a9b8cb");
        Div cell = new Div(value, lbl);
        cell.getStyle().set("display", "flex").set("flex-direction", "column").set("gap", "4px");
        return cell;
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
                    .set("flex", "0 0 18px")
                    .set("min-width", "53.5px")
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
        postItems.clear();
        for (JsonNode hit : hits)
            postItems.add(hit.path("_source"));
        posts.setItems(postItems);
    }

    private Div renderPostCard(JsonNode p) {
        String time = FMT.format(Instant.parse(p.path("eventTime").asText()));
        Span meta = new Span(p.path("did").asText() + " · " + time);
        meta.getStyle().set("color", "#a9b8cb").set("font-size", "0.85em");
        Div card = new Div(meta, new Div(new Span(p.path("text").asText())));
        card.getStyle()
                .set("background", "#1c293b")
                .set("border-radius", "12px")
                .set("padding", "18px")
                .set("margin-bottom", "8px")
                .set("color", "#e8edf2")
                .set("white-space", "pre-wrap")
                .set("overflow-wrap", "anywhere");
        return card;
    }
}
