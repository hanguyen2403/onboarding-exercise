package org.nkha.exercise1.ques13.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.nkha.exercise1.ques13.dto.BatchPullResponse;
import org.nkha.exercise1.ques13.event.GenericEvent;
import org.nkha.exercise1.ques13.kafka.Ques13KafkaProps;
import org.nkha.exercise1.ques13.kafka.TopicNames;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

@Service
public class BatchConsumerService {

    private final ConsumerFactory<String, String> consumerFactory;

    private final OffsetEstimator offsetEstimator;

    private final TopicNames topicNames;

    private final ObjectMapper objectMapper;

    private final Ques13KafkaProps kafkaProps;

    public BatchConsumerService(ConsumerFactory<String, String> consumerFactory,
            OffsetEstimator offsetEstimator,
            TopicNames topicNames,
            ObjectMapper objectMapper,
            Ques13KafkaProps kafkaProps) {
        this.consumerFactory = consumerFactory;
        this.offsetEstimator = offsetEstimator;
        this.topicNames = topicNames;
        this.objectMapper = objectMapper;
        this.kafkaProps = kafkaProps;
    }

    public BatchPullResponse pullBatch(int maxEvents, long timeoutMs) {
        List<GenericEvent> events = new ArrayList<>();

        String consumerGroup = kafkaProps.getGroupId();
        String clientId = "batch-consumer-" + System.currentTimeMillis();

        System.out.printf("🔄 Starting batch pull: group=%s, topic=%s, maxEvents=%d%n",
                consumerGroup, topicNames.getQues13Topic(), maxEvents);

        try (Consumer<String, String> consumer = consumerFactory.createConsumer(consumerGroup, clientId)) {
            String topic = topicNames.getQues13Topic();

            consumer.subscribe(Collections.singletonList(topic));

            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(timeoutMs));

            System.out.printf("📥 Polled %d records from topic %s%n", records.count(), topic);

            int eventCount = 0;
            // ✅ FIX: Track highest offset per partition
            Map<TopicPartition, Long> processedOffsets = new HashMap<>();

            for (ConsumerRecord<String, String> record : records) {
                if (eventCount >= maxEvents) {
                    System.out.printf("⏹️ Reached maxEvents limit (%d), stopping processing%n", maxEvents);
                    break;
                }

                GenericEvent event = convertToGenericEvent(record);
                events.add(event);
                eventCount++;

                // ✅ FIX: Track highest offset for each partition
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                processedOffsets.put(tp, record.offset());

                System.out.printf("✅ Processed event from partition %d, offset %d%n",
                        record.partition(), record.offset());
            }

            // ✅ FIX: Commit offsets for all processed partitions
            if (!processedOffsets.isEmpty()) {
                Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

                for (Map.Entry<TopicPartition, Long> entry : processedOffsets.entrySet()) {
                    TopicPartition tp = entry.getKey();
                    Long highestOffset = entry.getValue();

                    // Commit offset = highest processed + 1 (next offset to read)
                    offsetsToCommit.put(tp, new OffsetAndMetadata(highestOffset + 1));

                    System.out.printf("📝 Will commit partition %d at offset %d%n",
                            tp.partition(), highestOffset + 1);
                }

                consumer.commitSync(offsetsToCommit);
                System.out.printf("✅ Committed offsets for %d partitions%n", offsetsToCommit.size());

            } else {
                System.out.println("ℹ️ No records processed, nothing to commit");
            }

            long remainingMessages = offsetEstimator.estimateRemainingMessages(topic, consumerGroup);

            System.out.printf("📊 Batch summary: processed=%d, remaining=%d%n", eventCount, remainingMessages);

            return new BatchPullResponse(
                    events,
                    remainingMessages,
                    remainingMessages > 0
            );

        } catch (Exception e) {
            System.err.printf("💥 Error in pullBatch: %s%n", e.getMessage());
            e.printStackTrace();
            throw new RuntimeException("Failed to pull batch from Kafka", e);
        }
    }

    private GenericEvent convertToGenericEvent(ConsumerRecord<String, String> record) {
        try {
            Object payload;
            try {
                payload = objectMapper.readValue(record.value(), Object.class);
            } catch (Exception e) {
                payload = record.value();
            }

            return new GenericEvent(
                    record.key() != null ? record.key() : UUID.randomUUID().toString(),
                    Instant.ofEpochMilli(record.timestamp()),
                    "generic-event",
                    payload,
                    record.partition(),
                    record.offset()
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert record to GenericEvent", e);
        }
    }
}
