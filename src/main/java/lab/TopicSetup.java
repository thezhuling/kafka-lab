package lab;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

/**
 * Creates the lab topics through the Admin API (what kafka-topics.sh does underneath). Replication
 * factor follows the cluster: 1 on the single node, 3 on the three-node stack.
 */
final class TopicSetup {

    /** name, partitions, topic configs, what it is for. */
    private record Spec(String name, int partitions, Map<String, String> configs, String purpose) {}

    private static final List<Spec> TOPICS = List.of(
            new Spec("lab-basics", 3, Map.of(), "E0.2 ordering, E0.4 consumer groups"),
            // 1 MB is the smallest segment.bytes Kafka 4.x accepts (KIP-1030); retention 60 s.
            new Spec("lab-retention", 1,
                    Map.of("segment.bytes", "1048576", "retention.ms", "60000"),
                    "E0.1 segments and time-based deletion"),
            new Spec("lab-codec", 1, Map.of(), "E0.3 one batch per codec, all in one segment file"),
            new Spec("lab-producer", 12, Map.of(), "stage 1 producer experiments"),
            // ~95 MB per batch (the default is 1 MB; socket.request.max.bytes caps a request at 100 MB),
            // so E1.2 can watch BufferPool slots without the oversized-batch failure of E1.2b.
            new Spec("lab-bigbatch", 12, Map.of("max.message.bytes", "100000000"),
                    "E1.2 BufferPool slots, 64 MB batches allowed"));

    private TopicSetup() {}

    static void run(String[] argv) throws Exception {
        var args = Args.parse(argv, AdminClientConfig.configNames(),
                Map.of("bootstrap", "bootstrap servers (default 127.0.0.1:9092)"));
        var props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, args.str("bootstrap", "127.0.0.1:9092"));
        props.putAll(args.client());

        try (var admin = Admin.create(props)) {
            var cluster = admin.describeCluster();
            var nodes = cluster.nodes().get();
            short rf = (short) Math.min(3, nodes.size());
            System.out.printf("cluster %s, controller %s, %d node(s): %s%n",
                    cluster.clusterId().get(), cluster.controller().get().idString(), nodes.size(),
                    nodes.stream().map(n -> n.id() + "@" + n.host() + ":" + n.port()).toList());

            for (Spec s : TOPICS) {
                var topic = new NewTopic(s.name(), s.partitions(), rf).configs(s.configs());
                try {
                    admin.createTopics(List.of(topic)).all().get();
                    System.out.printf("created %-14s partitions=%-3d rf=%d %s  (%s)%n",
                            s.name(), s.partitions(), rf, s.configs(), s.purpose());
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) {
                        throw e;
                    }
                    System.out.printf("exists  %-14s (%s)%n", s.name(), s.purpose());
                }
            }
        }
    }
}
