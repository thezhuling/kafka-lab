import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * 第 6 课：同步发送。每条都 send(...).get()，等 broker 确认了才发下一条。
 *
 *   bin/learn SyncProducer 5 1000    发 5 条，linger.ms=1000
 *   bin/learn SyncProducer 5 0       发 5 条，linger.ms=0
 */
public class SyncProducer {

    public static void main(String[] args) throws Exception {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 5;
        String linger = args.length > 1 ? args[1] : "1000";

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 一个 batch 最多等多久再发
        props.put(ProducerConfig.LINGER_MS_CONFIG, linger);

        // try 结束时自动 close()
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.printf("linger.ms=%s，同步发送 %d 条%n", linger, count);
            long start = System.currentTimeMillis();

            for (int n = 1; n <= count; n++) {
                long before = System.currentTimeMillis();
                // get() 一直等到 broker 确认写入才返回，所以下一条要等这一条
                RecordMetadata metadata = producer.send(new ProducerRecord<>("sync-demo", "order-" + n, "sync-" + n)).get();
                long after = System.currentTimeMillis();
                System.out.printf("+%5d ms  第 %d 条已写入 partition=%d offset=%d，这一条等了 %d ms%n",
                        after - start, n, metadata.partition(), metadata.offset(), after - before);
            }
            System.out.printf("+%5d ms  %d 条全部发完%n", System.currentTimeMillis() - start, count);
        }
    }
}
