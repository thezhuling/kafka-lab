package lab;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;

/**
 * Flips one topic config back and forth on a timer, through the Admin API (a kafka-configs.sh call
 * starts a JVM and takes seconds; this takes milliseconds, so a run gets many flip moments).
 * E1.7 uses it to switch min.insync.replicas between "the current ISR is enough" and "it is not",
 * so a produce request can be rejected while the one right behind it is accepted.
 *
 * <p>Always leaves the config deleted (back to the broker default) when it ends.
 */
final class ConfigFlip {

    private static final Map<String, String> OPTIONS = new LinkedHashMap<>();

    static {
        OPTIONS.put("topic", "topic (required)");
        OPTIONS.put("config", "topic config name (default min.insync.replicas)");
        OPTIONS.put("values", "comma-separated values to cycle through (required), e.g. 3,2");
        OPTIONS.put("period-ms", "how long each value stays (default 300)");
        OPTIONS.put("delay", "seconds to wait before the first flip (default 0)");
        OPTIONS.put("duration", "seconds to keep flipping (default 10)");
        OPTIONS.put("bootstrap", "bootstrap servers (default 127.0.0.1:9092)");
    }

    private ConfigFlip() {}

    static void run(String[] argv) throws Exception {
        var args = Args.parse(argv, Set.of(), OPTIONS);
        String topic = args.str("topic", null);
        String values = args.str("values", null);
        if (topic == null || values == null) {
            throw new Args.Usage("--topic and --values are required");
        }
        String name = args.str("config", "min.insync.replicas");
        long period = args.lng("period-ms", 300);
        long delayMs = args.lng("delay", 0) * 1000;
        long durationMs = args.lng("duration", 10) * 1000;
        String[] cycle = values.split(",");

        var props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args.str("bootstrap", "127.0.0.1:9092"));
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "lab-flip");
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        try (var admin = Admin.create(props)) {
            Thread.sleep(delayMs);
            long start = System.currentTimeMillis();
            int flips = 0;
            try {
                for (int i = 0; System.currentTimeMillis() - start < durationMs; i++) {
                    String v = cycle[i % cycle.length];
                    var op = new AlterConfigOp(new ConfigEntry(name, v), AlterConfigOp.OpType.SET);
                    long t0 = System.nanoTime();
                    admin.incrementalAlterConfigs(Map.of(resource, List.of(op))).all().get();
                    flips++;
                    System.out.printf(Locale.ROOT, "%tT.%<tL %s=%s (%.0f ms)%n", System.currentTimeMillis(), name, v,
                            (System.nanoTime() - t0) / 1e6);
                    Thread.sleep(period);
                }
            } finally {
                var op = new AlterConfigOp(new ConfigEntry(name, ""), AlterConfigOp.OpType.DELETE);
                admin.incrementalAlterConfigs(Map.of(resource, List.of(op))).all().get();
                System.out.printf(Locale.ROOT, "%tT.%<tL %s deleted after %d flips%n", System.currentTimeMillis(), name, flips);
            }
        }
    }
}
