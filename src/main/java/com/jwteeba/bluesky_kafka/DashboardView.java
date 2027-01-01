package com.jwteeba.bluesky_kafka;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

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
        setMaxWidth("1200px");
        getStyle().set("margin", "0 auto").set("width", "100%").set("box-sizing", "border-box");

        metricsGrid.getStyle()
                .set("background", "#1c293b")
                .set("border-radius", "12px")
                .set("padding", "10px 0")
                .set("display", "flex")
                .set("flex-wrap", "nowrap")
                .set("align-items", "center")
                .set("gap", "0")
                .set("width", "100%")
                .set("box-sizing", "border-box")
                .set("overflow-x", "auto");
        metricsGrid.add(
                metricCell("Received / sec", mReceived),
                metricCell("Delivered / sec", mDelivered),
                metricCell("Mean delivery", mMeanDelivery),
                metricCell("Checkpoint age", mCheckpoint),
                metricCell("Reconnects", mReconnects),
                metricCell("Failures", mFailures),
                metricCell("Duplicates skipped", mDuplicates),
                metricCell("ClickHouse lag", mChLag),
                metricCell("OpenSearch lag", mOsLag));

        Button searchBtn = new Button("Search", e -> refresh());
        searchField.setPlaceholder("Search post text");
        searchField.setWidthFull();
        HorizontalLayout searchBar = new HorizontalLayout(searchField, searchBtn);
        searchBar.setWidthFull();
        searchBar.setFlexGrow(1, searchField);
        searchBar.setAlignItems(Alignment.BASELINE);

        chart.setHeight("200px");
        chart.getStyle().set("display", "flex").set("align-items", "end").set("gap", "5px").set("overflow-x", "auto");
        Span chartLabel = new Span("Posts per minute");
        chartLabel.getStyle().set("color", "#a9b8cb").set("font-size", "0.85em");
        Div chartCard = new Div(chartLabel, chart);
        chartCard.getStyle()
                .set("background", "#1c293b")
                .set("border-radius", "12px")
                .set("padding", "18px")
                .set("width", "100%")
                .set("box-sizing", "border-box");

        posts.setHeight("600px");
        posts.setWidthFull();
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
                status.setText(err != null ? err.path("error").asString("Error") : "Error");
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
            if (!r.getStatusCode().is2xxSuccessful())
                return;
            JsonNode m = (JsonNode) r.getBody();
            mReceived.setText(m.path("receivedPerSec").asString("-"));
            mDelivered.setText(m.path("deliveredPerSec").asString("-"));
            mMeanDelivery.setText(m.path("meanDeliveryMs").asString("-"));
            mCheckpoint.setText(m.path("checkpointAge").asString("-"));
            mReconnects.setText(m.path("reconnects").asString("-"));
            mFailures.setText(m.path("failures").asString("-"));
            mDuplicates.setText(m.path("duplicates").asString("-"));
            mChLag.setText(m.path("clickhouseLag").asString("-"));
            mOsLag.setText(m.path("opensearchLag").asString("-"));
        } catch (Exception ignored) {
        }
    }

    private Div metricCell(String label, Span value) {
        value.getStyle().set("font-size", "1.1em").set("font-weight", "600").set("color", "#52aaff");
        Span lbl = new Span(label);
        lbl.getStyle().set("font-size", "0.78em").set("color", "#a9b8cb").set("white-space", "nowrap");
        Div cell = new Div(value, lbl);
        cell.getStyle()
                .set("display", "flex")
                .set("flex-direction", "column")
                .set("align-items", "center")
                .set("gap", "2px")
                .set("padding", "8px 10px")
                .set("flex", "1 1 0")
                .set("min-width", "0")
                .set("border-right", "1px solid #2e3f52");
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
                    .set("flex", "1 0 18px")
                    .set("min-width", "12px")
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
        String time = FMT.format(Instant.parse(p.path("eventTime").asString()));
        Span meta = new Span(p.path("did").asString() + " · " + time);
        meta.getStyle().set("color", "#a9b8cb").set("font-size", "0.85em");
        Div card = new Div(meta, new Div(new Span(p.path("text").asString())));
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
