import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * 第 5 课：最小的生产者。
 *
 *   bin/learn MyProducer 5            发 5 条，最后调用 close()
 *   bin/learn MyProducer 5 no-close   发 5 条，不调用 close() 直接结束
 */
public class MyProducer {

    public static void main(String[] args) throws InterruptedException {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 5;
        boolean noClose = args.length > 1 && args[1].equals("no-close");

        Properties props = new Properties();
        // 连哪台 broker：和 bin/k 不同，这里是从 Mac 上直接连，走 HOST 监听器
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        // key 和 value 都是字符串，发送前要转成字节
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // 故意设成 1 秒：消息先在内存里攒 1 秒再发出去，让「异步」看得见。第 6 课细讲
        props.put(ProducerConfig.LINGER_MS_CONFIG, "1000");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        long start = System.currentTimeMillis();

        for (int i = 1; i <= count; i++) {
            int n = i;
            ProducerRecord<String, String> record = new ProducerRecord<>("java-demo", "order-" + n, "hello-" + n);

            // send() 的第二个参数是回调：broker 确认写入（或失败）之后，才会被调用
            producer.send(record, (metadata, exception) -> {
                long t = System.currentTimeMillis() - start;
                if (exception != null) {
                    System.out.printf("+%5d ms  第 %d 条发送失败：%s%n", t, n, exception);
                } else {
                    System.out.printf("+%5d ms  第 %d 条已写入 partition=%d offset=%d%n",
                            t, n, metadata.partition(), metadata.offset());
                }
            });
            System.out.printf("+%5d ms  第 %d 条 send() 已返回%n", System.currentTimeMillis() - start, n);
        }

        if (noClose) {
            System.out.printf("+%5d ms  不调用 close()，程序直接结束%n", System.currentTimeMillis() - start);
            return;
        }
        // 假装业务还在忙别的事，2 秒后才关闭
        Thread.sleep(2000);
        // 把内存里还没发出去的消息发完、等 broker 确认，再关闭
        producer.close();
        System.out.printf("+%5d ms  close() 完成%n", System.currentTimeMillis() - start);
    }
}
