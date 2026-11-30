package lab;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Reads one partition from the start to its current end and compares the "seq" header (the send
 * index LabProducer --stamp=true wrote) with the order the records sit in the log.
 *
 * <ul>
 *   <li>duplicate: a seq already seen earlier in the log (the same record written twice);</li>
 *   <li>out of order: the first copy of a seq that sits after a bigger seq (written later than a
 *       record sent after it);</li>
 *   <li>missing: a seq below --sent that never shows up.</li>
 * </ul>
 * No consumer group, no committed offsets: assign() + seekToBeginning().
 */
final class SeqCheck {

    private static final Map<String, String> OPTIONS = new LinkedHashMap<>();

    static {
        OPTIONS.put("topic", "topic to read (required)");
        OPTIONS.put("partition", "partition (default 0)");
        OPTIONS.put("sent", "how many records the producer sent (seq 0..sent-1); 0 = take the largest seq + 1");
        OPTIONS.put("examples", "how many examples of each kind to print (default 5)");
    }

    private SeqCheck() {}

    static void run(String[] argv) {
        var args = Args.parse(argv, Set.of(), OPTIONS);
        String topic = args.str("topic", null);
        if (topic == null) {
            throw new Args.Usage("--topic is required");
        }
        var tp = new TopicPartition(topic, args.integer("partition", 0));
        int examples = args.integer("examples", 5);

        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "lab-check");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        var seen = new BitSet();
        var firstOffset = new HashMap<Long, Long>();
        long records = 0;
        long unstamped = 0;
        long duplicates = 0;
        long outOfOrder = 0;
        long maxSeq = -1;
        long maxSeqOffset = -1;
        List<String> dupExamples = new ArrayList<>();
        List<String> oooExamples = new ArrayList<>();

        try (var consumer = new KafkaConsumer<byte[], byte[]>(props)) {
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            while (consumer.position(tp) < end) {
                for (var r : consumer.poll(Duration.ofSeconds(2)).records(tp)) {
                    if (r.offset() >= end) {
                        break;
                    }
                    records++;
                    Header h = r.headers().lastHeader("seq");
                    if (h == null) {
                        unstamped++;
                        continue;
                    }
                    long seq = ByteBuffer.wrap(h.value()).getLong();
                    if (seen.get((int) seq)) {
                        duplicates++;
                        if (dupExamples.size() < examples) {
                            dupExamples.add(String.format(Locale.ROOT, "offset %d: seq %d 第二次出现（第一次在 offset %d）",
                                    r.offset(), seq, firstOffset.get(seq)));
                        }
                        continue;
                    }
                    seen.set((int) seq);
                    firstOffset.put(seq, r.offset());
                    if (seq < maxSeq) {
                        outOfOrder++;
                        if (oooExamples.size() < examples) {
                            oooExamples.add(String.format(Locale.ROOT, "offset %d: seq %d 排在 seq %d（offset %d）后面",
                                    r.offset(), seq, maxSeq, maxSeqOffset));
                        }
                    } else {
                        maxSeq = seq;
                        maxSeqOffset = r.offset();
                    }
                }
            }
        }

        long sent = args.lng("sent", 0);
        long expected = sent > 0 ? sent : maxSeq + 1;
        long missing = expected - seen.get(0, (int) expected).cardinality();
        System.out.printf(Locale.ROOT, "check %s: %d records on disk, %d distinct seq, duplicates %d, out of order %d, "
                        + "missing %d of %d%s%n",
                tp, records, seen.cardinality(), duplicates, outOfOrder, missing, expected,
                unstamped > 0 ? ", " + unstamped + " without seq header" : "");
        dupExamples.forEach(e -> System.out.println("  dup  " + e));
        oooExamples.forEach(e -> System.out.println("  ooo  " + e));
    }
}
