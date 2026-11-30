import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

/**
 * 第 8 课：处理太慢，被踢出消费组。rebalance 风暴的缩小版。
 *
 *   bin/learn SlowConsumer 1500 10    一批最多 10 条，每条处理 1.5 秒：一批要 15 秒，超过 10 秒
 *   bin/learn SlowConsumer 1500 5     一批最多 5 条：一批 7.5 秒，不到 10 秒
 *
 * 读 topic slow-demo，消费组 slow-demo。按 Ctrl-C 正常关闭（要等手上这一批处理完）。
 */
public class SlowConsumer {

    public static void main(String[] args) throws InterruptedException {
        long perRecordMs = args.length > 0 ? Long.parseLong(args[0]) : 1500;
        int maxPollRecords = args.length > 1 ? Integer.parseInt(args[1]) : 10;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "slow-demo");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 和 Spring Kafka 的默认做法一样：一批处理完，手动提交一次书签
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // 一次 poll() 最多拿几条
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(maxPollRecords));
        // 两次 poll() 之间最多隔多久。默认 300000（5 分钟），这里缩到 10 秒，省得干等
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "10000");
        // 经典消费组协议，和 3.6.2 客户端的默认一样
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
            }
        }));

        System.out.printf("%s  一批最多 %d 条 × 每条 %.1f 秒 = %.1f 秒；max.poll.interval.ms = 10 秒%n",
                now(), maxPollRecords, perRecordMs / 1000.0, maxPollRecords * perRecordMs / 1000.0);
        try {
            consumer.subscribe(List.of("slow-demo"), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    System.out.printf("%s  分到分区 %s%n", now(), partitions);
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        System.out.printf("%s  交出分区 %s%n", now(), partitions);
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    System.out.printf("%s  分区被收走了（已经不在组里）%s%n", now(), partitions);
                }
            });
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }
                long last = -1;
                System.out.printf("%s  poll() 拿到 %d 条，开始处理%n", now(), records.count());
                for (ConsumerRecord<String, String> r : records) {
                    // 模拟业务处理：每条花 perRecordMs 毫秒
                    Thread.sleep(perRecordMs);
                    System.out.printf("%s    处理完 offset=%d value=%s%n", now(), r.offset(), r.value());
                    last = r.offset();
                }
                try {
                    consumer.commitSync();
                    System.out.printf("%s  提交书签成功，下次从 offset %d 读%n", now(), last + 1);
                } catch (CommitFailedException e) {
                    System.out.printf("%s  提交书签失败：%s%n", now(), e.getClass().getSimpleName());
                }
            }
        } catch (WakeupException e) {
            // Ctrl-C
        } finally {
            consumer.close();
            System.out.printf("%s  已正常关闭%n", now());
        }
    }

    private static String now() {
        return LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss"));
    }
}
