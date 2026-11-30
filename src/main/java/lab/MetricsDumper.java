package lab;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;

/**
 * Every few seconds: one console line and one CSV row with the producer's own metrics (group
 * {@code producer-metrics}, the same numbers JMX and Micrometer expose) next to the lab's send
 * accounting. The metric names are the ones to look for in production dashboards.
 */
final class MetricsDumper implements AutoCloseable {

    /** producer-metrics names, in CSV column order. Missing ones (older clients) print as blank. */
    static final List<String> METRICS = List.of(
            "record-send-rate",          // records/s handed to the broker
            "records-per-request-avg",
            "batch-size-avg",            // bytes per batch (after compression)
            "batch-size-max",
            "record-queue-time-avg",     // ms a batch waited in the accumulator: ≈ linger.ms when not full
            "record-queue-time-max",
            "request-latency-avg",       // ms per produce request (network + broker)
            "compression-rate-avg",      // compressed / uncompressed, lower is better
            "bufferpool-wait-ratio",     // fraction of time appenders waited for buffer memory
            "waiting-threads",           // threads blocked on buffer memory right now
            "buffer-available-bytes",
            "buffer-total-bytes",
            "requests-in-flight",
            "record-retry-rate",
            "record-error-rate",
            "outgoing-byte-rate");

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final Producer<?, ?> producer;
    private final SendAccounting accounting;
    private final String label;
    private final PrintWriter csv;
    private final long startNanos = System.nanoTime();
    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "metrics-dumper"));
    private long lastSent;

    MetricsDumper(Producer<?, ?> producer, SendAccounting accounting, String label, String csvPath)
            throws IOException {
        this.producer = producer;
        this.accounting = accounting;
        this.label = label;
        if (csvPath == null) {
            this.csv = null;
        } else {
            Path path = Path.of(csvPath);
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
            boolean fresh = !Files.exists(path) || Files.size(path) == 0;
            this.csv = new PrintWriter(Files.newBufferedWriter(path,
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND));
            if (fresh) {
                var header = new ArrayList<>(List.of("time", "label", "elapsed_s", "sent", "acked", "failed",
                        "thrown", "send_call_max_ms", "ack_p50_ms", "ack_p99_ms", "ack_max_ms"));
                header.addAll(METRICS);
                csv.println(String.join(",", header));
            }
        }
    }

    void start(int intervalSeconds) {
        timer.scheduleAtFixedRate(this::dump, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    /** One row now (also called once at the end, after flush). */
    synchronized void dump() {
        var values = read();
        var interval = accounting.interval();
        double elapsed = (System.nanoTime() - startNanos) / 1e9;
        long sent = accounting.sent();
        long sentDelta = sent - lastSent;
        lastSent = sent;

        System.out.printf(Locale.ROOT,
                "%s %5.0fs sent=%-8d(+%d) acked=%-8d failed=%d thrown=%d | send() max %.1f ms | ack p50 %.1f p99 %.1f ms"
                        + " | queue-time %.1f ms, batch %.0f B, rec/req %.1f, compr %.3f"
                        + " | pool wait %.3f, waiting %s, avail %.1f MB%n",
                LocalTime.now().format(TIME), elapsed, sent, sentDelta, accounting.acked(), accounting.failed(),
                accounting.thrown(), interval.sendCallMaxMs(), interval.ack().percentileMs(0.5),
                interval.ack().percentileMs(0.99), num(values, "record-queue-time-avg"),
                num(values, "batch-size-avg"), num(values, "records-per-request-avg"),
                num(values, "compression-rate-avg"), num(values, "bufferpool-wait-ratio"),
                fmt(values.get("waiting-threads")), num(values, "buffer-available-bytes") / (1 << 20));

        if (csv != null) {
            var row = new ArrayList<String>(List.of(LocalTime.now().format(TIME), label,
                    String.format(Locale.ROOT, "%.1f", elapsed), Long.toString(sent),
                    Long.toString(accounting.acked()), Long.toString(accounting.failed()),
                    Long.toString(accounting.thrown()), fmt(interval.sendCallMaxMs()),
                    fmt(interval.ack().percentileMs(0.5)), fmt(interval.ack().percentileMs(0.99)),
                    fmt(interval.ack().maxMs())));
            METRICS.forEach(m -> row.add(fmt(values.get(m))));
            csv.println(String.join(",", row));
            csv.flush();
        }
    }

    private Map<String, Object> read() {
        var out = new LinkedHashMap<String, Object>();
        Map<MetricName, ? extends Metric> metrics = producer.metrics();
        metrics.forEach((name, metric) -> {
            if ("producer-metrics".equals(name.group()) && METRICS.contains(name.name())) {
                out.put(name.name(), metric.metricValue());
            }
        });
        return out;
    }

    private static double num(Map<String, Object> values, String name) {
        return values.get(name) instanceof Number n && !Double.isNaN(n.doubleValue()) ? n.doubleValue() : 0;
    }

    private static String fmt(Object v) {
        if (v instanceof Double d) {
            return d.isNaN() || d.isInfinite() ? "" : String.format(Locale.ROOT, "%.3f", d);
        }
        return v == null ? "" : v.toString();
    }

    @Override
    public void close() {
        timer.shutdownNow();
        if (csv != null) {
            csv.close();
        }
    }
}
