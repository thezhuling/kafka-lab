package lab;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/**
 * Watches a consumer group from the outside, the way kafka-consumer-groups.sh --describe does, once
 * a second: group state, who owns which partition, committed offset and log end per partition.
 * Prints a line only when something changed (and every 10 s regardless), so the log reads as a
 * timeline of rebalances and commit progress.
 */
final class GroupProbe {

    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private GroupProbe() {}

    @SuppressWarnings("deprecation") // state(): still there in 4.x (groupState() is 4.0+), the only one in 3.x
    static void run(String[] argv) throws Exception {
        var args = Args.parse(argv, AdminClientConfig.configNames(), Map.of(
                "group", "consumer group (default lab-consumer)",
                "topic", "topic (default lab-consumer)",
                "interval", "ms between samples (default 1000)",
                "t0", "epoch ms that times are relative to (default: start)",
                "csv", "also write every sample to this CSV: epoch_ms,t,state,members,end,committed,lag, then"
                        + " c<p>,e<p> per partition (a missing commit counts as 0)"));
        String group = args.str("group", "lab-consumer");
        String topic = args.str("topic", "lab-consumer");
        long interval = args.lng("interval", 1000);
        long t0 = args.lng("t0", System.currentTimeMillis());
        String csvPath = args.str("csv", "");
        var props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.putAll(args.client());

        try (var admin = Admin.create(props);
                var csv = csvPath.isEmpty() ? null : new java.io.PrintWriter(new java.io.FileWriter(csvPath, true))) {
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
            var specs = new HashMap<TopicPartition, OffsetSpec>();
            for (int p = 0; p < partitions; p++) {
                specs.put(new TopicPartition(topic, p), OffsetSpec.latest());
            }
            if (csv != null) {
                var head = new StringBuilder("epoch_ms,t,state,members,end,committed,lag");
                for (int p = 0; p < partitions; p++) {
                    head.append(",c").append(p).append(",e").append(p);
                }
                csv.println(head);
                csv.flush();
            }
            String last = "";
            long lastPrint = 0;
            while (!Thread.currentThread().isInterrupted()) {
                long now = System.currentTimeMillis();
                String line;
                try {
                    var desc = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get();
                    var owners = new TreeMap<Integer, String>();
                    desc.members().forEach(m -> m.assignment().topicPartitions()
                            .forEach(tp -> owners.put(tp.partition(), m.clientId())));
                    var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
                    var ends = admin.listOffsets(specs).all().get();
                    var progress = new TreeMap<Integer, String>();
                    for (var tp : specs.keySet()) {
                        var c = committed.get(tp);
                        progress.put(tp.partition(), (c == null ? "-" : Long.toString(c.offset())) + "/"
                                + ends.get(tp).offset());
                    }
                    if (csv != null) {
                        long endSum = 0;
                        long commitSum = 0;
                        var cols = new StringBuilder();
                        for (int p = 0; p < partitions; p++) {
                            var tp = new TopicPartition(topic, p);
                            var c = committed.get(tp);
                            long co = c == null ? 0 : c.offset();
                            long en = ends.get(tp).offset();
                            endSum += en;
                            commitSum += co;
                            cols.append(',').append(co).append(',').append(en);
                        }
                        csv.printf(Locale.ROOT, "%d,%.3f,%s,%d,%d,%d,%d%s%n", now, (now - t0) / 1000.0, desc.state(),
                                desc.members().size(), endSum, commitSum, endSum - commitSum, cols);
                        csv.flush();
                    }
                    line = String.format(Locale.ROOT, "state=%-19s members=%d owners=%s committed/end=%s",
                            desc.state(), desc.members().size(),
                            owners.entrySet().stream().map(e -> "p" + e.getKey() + ":" + e.getValue())
                                    .collect(Collectors.joining(",", "[", "]")),
                            progress.entrySet().stream().map(e -> "p" + e.getKey() + ":" + e.getValue())
                                    .collect(Collectors.joining(",", "[", "]"))) + epochs(desc);
                } catch (ExecutionException e) {
                    line = "error " + e.getCause();
                }
                if (!line.equals(last) || now - lastPrint >= 10_000) {
                    System.out.printf(Locale.ROOT, "%s t=%7.1f probe  %s%n", LocalTime.now().format(CLOCK),
                            (now - t0) / 1000.0, line);
                    System.out.flush();
                    last = line;
                    lastPrint = now;
                }
                Thread.sleep(Math.max(0, interval - (System.currentTimeMillis() - now)));
            }
        }
    }

    /**
     * " type=Consumer epoch=7 target=7" for a KIP-848 group (group epoch: bumped on every change of the
     * target assignment; target assignment epoch). A classic group has no group epoch, and 3.x clients
     * have neither method: then "". Reflection, so the class still compiles against 3.6.2.
     */
    private static String epochs(Object desc) {
        try {
            Object type = desc.getClass().getMethod("type").invoke(desc);
            Object epoch = desc.getClass().getMethod("groupEpoch").invoke(desc);
            Object target = desc.getClass().getMethod("targetAssignmentEpoch").invoke(desc);
            if (epoch instanceof java.util.Optional<?> e && e.isPresent()) {
                return " type=" + type + " epoch=" + e.get() + " target="
                        + (target instanceof java.util.Optional<?> t && t.isPresent() ? t.get() : "-");
            }
            return " type=" + type;
        } catch (ReflectiveOperationException e) {
            return "";
        }
    }
}
