package lab;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.locks.LockSupport;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * A producer you can turn every knob of, sending at a fixed rate so experiments measure the
 * client and not a for-loop's drop path.
 *
 * <p>Client defaults are left alone on purpose (only bootstrap, serializers and client.id are
 * set): the ProducerConfig line in the startup log shows what this client version defaults to,
 * which differs between 3.6.2 and 4.x.
 */
final class LabProducer {

    private static final Map<String, String> OPTIONS = new LinkedHashMap<>();

    static {
        OPTIONS.put("topic", "topic (default lab-producer)");
        OPTIONS.put("rate", "records/s, 0 = as fast as possible (default 3400 ≈ one busy instance)");
        OPTIONS.put("duration", "seconds to send (default 30); ignored when --count is set");
        OPTIONS.put("count", "records to send instead of a duration");
        OPTIONS.put("size", "approximate record value size in bytes (default 1800)");
        OPTIONS.put("mode", "async (callback) | sync (send().get() per record) (default async)");
        OPTIONS.put("key", "none | seq | mod:N (default none: the built-in sticky partitioner decides)");
        OPTIONS.put("interval", "metrics line every N seconds (default 5)");
        OPTIONS.put("csv", "append metric rows to this CSV file");
        OPTIONS.put("label", "label column in the CSV (default: the mode)");
        OPTIONS.put("seed", "payload pool seed (default 42)");
        OPTIONS.put("prefetch", "true = fetch the topic's metadata before the clock starts, so the first send() does not "
                + "block and the schedule does not start with a catch-up burst (default false)");
        OPTIONS.put("stamp", "true = put the send index in header \"seq\" (8-byte big-endian), so bin/lab check can "
                + "find duplicates and records out of send order (default false)");
        OPTIONS.put("raw", "k=v[,k=v...] passed to the client unchecked, even keys this client version does not know "
                + "(e.g. compression.zstd.level on 3.6.2, the way Spring passes unknown properties)");
    }

    private static final String NETWORK_THREAD = "kafka-producer-network-thread";

    private LabProducer() {}

    private static long networkThreadCpu(java.lang.management.ThreadMXBean threads) {
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.getName().startsWith(NETWORK_THREAD)) {
                return threads.getThreadCpuTime(t.threadId());
            }
        }
        return 0;
    }

    static void run(String[] argv) throws Exception {
        var args = Args.parse(argv, ProducerConfig.configNames(), OPTIONS);
        String topic = args.str("topic", "lab-producer");
        double rate = args.dbl("rate", 3400);
        long count = args.lng("count", 0);
        int duration = args.integer("duration", 30);
        int size = args.integer("size", 1800);
        boolean sync = switch (args.str("mode", "async")) {
            case "sync" -> true;
            case "async" -> false;
            default -> throw new Args.Usage("--mode must be async or sync");
        };
        String keyMode = args.str("key", "none");
        boolean stamp = Boolean.parseBoolean(args.str("stamp", "false"));
        int modulo = keyMode.startsWith("mod:") ? Integer.parseInt(keyMode.substring(4)) : 0;

        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "lab-producer");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.putAll(args.client());
        String raw = args.str("raw", null);
        if (raw != null) {
            for (String kv : raw.split(",")) {
                int eq = kv.indexOf('=');
                props.put(kv.substring(0, eq), kv.substring(eq + 1));
            }
        }

        byte[][] payloads = PayloadGenerator.pool(size, args.lng("seed", 42));
        double avgBytes = 0;
        for (byte[] p : payloads) {
            avgBytes += p.length;
        }
        avgBytes /= payloads.length;

        System.out.printf(Locale.ROOT, "topic=%s mode=%s key=%s rate=%s %s payload≈%.0f B (pool %d) overrides=%s%n",
                topic, sync ? "sync" : "async", keyMode, rate > 0 ? rate + "/s" : "unthrottled",
                count > 0 ? "count=" + count : "duration=" + duration + "s", avgBytes, payloads.length, args.client());

        var accounting = new SendAccounting();
        var partitions = new PartitionLog();
        var producer = new KafkaProducer<byte[], byte[]>(props);
        var dumper = new MetricsDumper(producer, accounting, args.str("label", sync ? "sync" : "async"),
                args.str("csv", null));
        dumper.start(args.integer("interval", 5));

        if (Boolean.parseBoolean(args.str("prefetch", "false"))) {
            producer.partitionsFor(topic);
        }
        var threads = java.lang.management.ManagementFactory.getThreadMXBean();
        long callerCpu0 = threads.getCurrentThreadCpuTime();
        long ioCpu0 = networkThreadCpu(threads);

        long intervalNanos = rate > 0 ? (long) (1e9 / rate) : 0;
        long start = System.nanoTime();
        long end = start + duration * 1_000_000_000L;
        long i = 0;
        try {
            for (; count > 0 ? i < count : System.nanoTime() < end; i++) {
                if (intervalNanos > 0) {
                    // Fixed schedule: record i is due at start + i*interval. Falling behind is not
                    // made up with a burst beyond what the schedule allows.
                    long due = start + i * intervalNanos;
                    long now;
                    while ((now = System.nanoTime()) < due) {
                        LockSupport.parkNanos(due - now);
                    }
                }
                byte[] value = payloads[(int) (i % payloads.length)];
                byte[] key = switch (keyMode) {
                    case "none" -> null;
                    case "seq" -> Long.toString(i).getBytes(StandardCharsets.UTF_8);
                    default -> Long.toString(i % modulo).getBytes(StandardCharsets.UTF_8);
                };
                partitions.ensure(i);
                final long index = i;
                long t0 = System.nanoTime();
                Future<RecordMetadata> future;
                try {
                    var record = new ProducerRecord<>(topic, key, value);
                    if (stamp) {
                        record.headers().add("seq", ByteBuffer.allocate(Long.BYTES).putLong(index).array());
                    }
                    future = producer.send(record, (md, e) -> {
                        accounting.completed(t0, e);
                        if (e == null) {
                            partitions.set(index, md.partition());
                        }
                    });
                } catch (KafkaException e) {
                    accounting.sendThrew(e);
                    continue;
                }
                accounting.sendReturned(System.nanoTime() - t0, value.length);
                if (sync) {
                    try {
                        future.get();
                    } catch (ExecutionException e) {
                        // already counted by the callback
                    }
                }
            }
            producer.flush();
            // CPU each thread spent from the first send() to the end of flush(): the caller thread
            // (runs send(), i.e. serialisation and appending into the batch) and the sender I/O thread.
            System.out.printf(Locale.ROOT, "%nthread cpu: send() caller %.0f ms, %s %.0f ms%n",
                    (threads.getCurrentThreadCpuTime() - callerCpu0) / 1e6, NETWORK_THREAD,
                    (networkThreadCpu(threads) - ioCpu0) / 1e6);
        } finally {
            dumper.dump();
            dumper.close();
            producer.close();
        }

        var ack = accounting.ackLatency();
        System.out.printf(Locale.ROOT,
                "%nsummary: sent=%d acked=%d failed=%d thrown=%d in %.1f s; %.1f MB uncompressed%n"
                        + "  send() call: max %.1f ms, %d call(s) blocked > %d ms%n"
                        + "  send→ack latency: mean %.1f, p50 %.1f, p99 %.1f, max %.1f ms%n"
                        + "  errors: %s%n",
                accounting.sent(), accounting.acked(), accounting.failed(), accounting.thrown(),
                (System.nanoTime() - start) / 1e9, accounting.sentBytes() / 1e6,
                accounting.sendCallMaxMs(), accounting.blockedCalls(), SendAccounting.BLOCKED_NANOS / 1_000_000,
                ack.meanMs(), ack.percentileMs(0.5), ack.percentileMs(0.99), ack.maxMs(),
                accounting.errors().isEmpty() ? "none" : accounting.errors());
        if (accounting.failed() > 0) {
            var fail = accounting.failLatency();
            System.out.printf(Locale.ROOT, "  send→failure latency: mean %.1f, p50 %.1f, max %.1f ms%n",
                    fail.meanMs(), fail.percentileMs(0.5), fail.maxMs());
        }
        accounting.firstMessages().forEach((k, m) -> System.out.println("  first " + k + ": " + m));
        System.out.println("  " + partitions.summarize(i, avgBytes).render());
    }
}
