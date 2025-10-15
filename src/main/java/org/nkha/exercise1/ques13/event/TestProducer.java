package org.nkha.exercise1.ques13.event;


import java.util.Properties;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.nkha.exercise1.ques13.kafka.TopicNames;
import org.springframework.stereotype.Component;

/**
 * Producer để tạo test data - Gửi messages vào topic với 3 partitions - Dùng để test consumer
 */
@Component
public class TestProducer {

    private final KafkaProducer<String, String> producer;

    private final TopicNames topicNames;

    public TestProducer(TopicNames topicNames) {
        this.topicNames = topicNames;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9093");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");

        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 1000);

        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Tạo test messages
     */
    public void produceTestMessages(int count) {
        System.out.printf("🚀 Producing %d test messages...%n", count);

        for (int i = 0; i < count; i++) {
            String key = "test-key-" + i;
            int partition = i % 3;
            String value = String.format(
                    "{\"id\":\"%s\",\"message\":\"Test message %d\",\"timestamp\":\"%s\",\"data\":\"Sample data for testing\"}",
                    key, i, java.time.Instant.now()
            );

            ProducerRecord<String, String> record = new ProducerRecord<>(
                    topicNames.getQues13Topic(),
                    partition,
                    key,
                    value
            );

            try {
                Future<RecordMetadata> future = producer.send(record);
                RecordMetadata metadata = future.get();

                System.out.printf("✅ Message %d: partition=%d, offset=%d%n",
                        i, metadata.partition(), metadata.offset());

            } catch (Exception e) {
                System.err.printf("❌ Failed to send message %d: %s%n", i, e.getMessage());
            }
        }

        System.out.println("🎉 Finished producing messages!");
    }
}

