import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 第 7 课：用指定的 acks 发几条消息，每条成功还是失败都打印出来。
 *
 *   bin/learn AcksProducer replicas all 6     往 replicas 发 6 条，acks=all
 *   bin/learn AcksProducer acks-loss 1 5      往 acks-loss 发 5 条，acks=1
 *
 * 连 3 节点集群。只通过 kafka-1（127.0.0.1:9092）拿集群信息，之后直接连各分区的 leader；这课不会停 kafka-1。
 */
public class AcksProducer {

    public static void main(String[] args) {
        String topic = args[0];
        String acks = args[1];
        int count = Integer.parseInt(args[2]);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 0：不等任何确认；1：leader 写进去就算成功；all：ISR 里的副本都写进去才算成功
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        // 一条消息从 send() 起最多折腾多久（含重试）才判失败。默认 120 秒，这里缩到 30 秒
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        // 一次请求等 broker 回复多久。默认 30 秒；它不能超过上面那个
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");

        AtomicInteger ok = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        long start = System.currentTimeMillis();

        System.out.printf("%s  acks=%s，往 %s 发 %d 条%n", now(), acks, topic, count);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int n = 1; n <= count; n++) {
                int no = n;
                // 带上发送时刻，几次运行的消息读出来能分清
                String value = "acks=" + acks + "#" + n + "@" + now();
                producer.send(new ProducerRecord<>(topic, "order-" + n, value), (metadata, e) -> {
                    double sec = (System.currentTimeMillis() - start) / 1000.0;
                    if (e == null) {
                        ok.incrementAndGet();
                        System.out.printf("%s  第 %d 条成功 partition=%d offset=%d（开始后 %.1f 秒）%n",
                                now(), no, metadata.partition(), metadata.offset(), sec);
                    } else {
                        failed.incrementAndGet();
                        System.out.printf("%s  第 %d 条失败 %s: %s（开始后 %.1f 秒）%n",
                                now(), no, e.getClass().getSimpleName(), e.getMessage(), sec);
                    }
                });
            }
        }
        // close() 会等所有消息都有了结果（成功或失败）才返回
        System.out.printf("%s  成功 %d 条，失败 %d 条%n", now(), ok.get(), failed.get());
    }

    private static String now() {
        return LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss"));
    }
}
