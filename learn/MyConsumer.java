import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Properties;

/**
 * 第 5 课：最小的消费者。
 *
 *   bin/learn MyConsumer          一直读，按 Ctrl-C 正常关闭
 *   bin/learn MyConsumer crash    读到第一批消息后立刻「崩溃」，模拟进程被 kill -9
 */
public class MyConsumer {

    public static void main(String[] args) {
        boolean crash = args.length > 0 && args[0].equals("crash");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "java-demo");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // 第 3 课的教训：没有书签时从最早开始读，新分区也不漏
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 这两项就是默认值，写出来是为了看得见：每 5 秒自动提交一次书签
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "5000");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // 按 Ctrl-C 时：叫醒正在 poll() 里等消息的主线程，等它 close() 完再退出
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try {
            consumer.subscribe(List.of("java-demo"));
            System.out.printf("%s  已启动，等待消息……%n", now());
            while (true) {
                // 最多等 1 秒；有消息就立刻返回一批
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> r : records) {
                    System.out.printf("%s  收到 key=%s partition=%d offset=%d value=%s%n",
                            now(), r.key(), r.partition(), r.offset(), r.value());
                }
                if (crash && !records.isEmpty()) {
                    System.out.printf("%s  模拟崩溃：进程立刻死掉，不做任何收尾%n", now());
                    Runtime.getRuntime().halt(1);
                }
            }
        } catch (WakeupException e) {
            // Ctrl-C 叫醒了 poll()，正常退出循环
        } finally {
            // 正常关闭：提交书签、离开消费组
            consumer.close();
            System.out.printf("%s  已正常关闭，书签已提交%n", now());
        }
    }

    private static LocalTime now() {
        return LocalTime.now().truncatedTo(ChronoUnit.SECONDS);
    }
}
