import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;

/**
 * 第 8 课：发送失败了，却没人知道。
 *
 *   bin/learn SilentProducer             send() 不挂回调，返回值也不看
 *   bin/learn SilentProducer callback    同样 3 条，每条都挂回调
 *
 * 写 topic silent-demo。第 2 条有 2 MB，超过生产者默认的 max.request.size（1 MB）。
 */
public class SilentProducer {

    public static void main(String[] args) {
        boolean withCallback = args.length > 0 && args[0].equals("callback");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        List<String> values = List.of("small-1", "x".repeat(2_000_000), "small-3");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int n = 1; n <= values.size(); n++) {
                String value = values.get(n - 1);
                ProducerRecord<String, String> record = new ProducerRecord<>("silent-demo", "msg-" + n, value);
                if (withCallback) {
                    int no = n;
                    producer.send(record, (metadata, e) -> {
                        if (e == null) {
                            System.out.printf("  回调：第 %d 条已写入 offset=%d%n", no, metadata.offset());
                        } else {
                            System.out.printf("  回调：第 %d 条发送失败 %s: %s%n", no, e.getClass().getSimpleName(), e.getMessage());
                        }
                    });
                } else {
                    // 返回值（Future）直接丢掉，也没有回调：发成功还是失败，程序都不知道
                    producer.send(record);
                }
                System.out.printf("第 %d 条 send() 已返回，消息大小 %d 字节%n", n, value.length());
            }
        }
        System.out.println("程序正常结束，没有抛出任何异常");
    }
}
