package org.nkha.exercise1.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.nkha.exercise1.dto.ManualBatchResponse;
import org.nkha.exercise1.event.ManualTopic.ManualBatchEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ManualBatchConsumerService {

    private static final String TOPIC_NAME = "manual-batch-topic";

    private static final int DEFAULT_PARTITION_COUNT = 3;

    private static final String CONSUMER_GROUP = "manual-batch-consumer-group";

    private final ConsumerFactory<String, Object> consumerFactory;

    @Value("${app.manual-batch.default-max-events:10}")
    private int defaultMaxEvents;

    public ManualBatchResponse consumeEvents(Integer maxEvents) {
        int eventsToConsume = maxEvents != null ? maxEvents : defaultMaxEvents;

        log.info("🎯 [MANUAL-BATCH] Starting manual consumption, max events: {}", eventsToConsume);

        KafkaConsumer<String, Object> consumer = createManualConsumer();

        try {
            // ✅ FIX 1: Manual assign to ALL partitions thay vì subscribe
            List<TopicPartition> allPartitions = createAllPartitions();
            consumer.assign(allPartitions);

            log.info("🔄 [MANUAL-BATCH] Manually assigned to all partitions: {}", allPartitions);

            // ✅ FIX 2: Seek to current positions for all partitions
            consumer.seekToEnd(allPartitions); // Get latest positions first
            Map<TopicPartition, Long> endPositions = new HashMap<>();
            for (TopicPartition partition : allPartitions) {
                endPositions.put(partition, consumer.position(partition));
            }

            // Seek back to committed positions
            for (TopicPartition partition : allPartitions) {
                try {
                    consumer.seekToBeginning(List.of(partition));
                    // Try to seek to last committed offset
                    var committed = consumer.committed(Set.of(partition));
                    if (committed.get(partition) != null) {
                        consumer.seek(partition, committed.get(partition).offset());
                    }
                } catch (Exception e) {
                    log.debug("⚠️ [MANUAL-BATCH] No committed offset for partition {}, starting from beginning",
                            partition.partition());
                }
            }

            log.info("🔄 [MANUAL-BATCH] Waiting for messages...");

            List<ManualBatchEvent> consumedEvents = new ArrayList<>();

            // ✅ FIX 3: Multiple polls với timeout để get messages from all partitions
            int pollAttempts = 0;
            int maxPollAttempts = 3;

            while (consumedEvents.size() < eventsToConsume && pollAttempts < maxPollAttempts) {
                ConsumerRecords<String, Object> records = consumer.poll(Duration.ofSeconds(2));

                if (records.isEmpty()) {
                    pollAttempts++;
                    log.info("🔄 [MANUAL-BATCH] Poll attempt {}/{} - no records", pollAttempts, maxPollAttempts);
                } else {
                    pollAttempts = 0; // Reset if we got records
                    processRecords(records, consumedEvents, eventsToConsume);
                    log.info("🎯 [MANUAL-BATCH] Processed {} records, total events: {}",
                            records.count(), consumedEvents.size());
                }
            }

            log.info("🎯 [MANUAL-BATCH] Total consumed {} events", consumedEvents.size());

            // ✅ FIX 4: Calculate messages left for ALL partitions
            long totalMessagesLeft = calculateAllPartitionsMessagesLeft(consumer, endPositions);

            // Manual commit offsets
            if (!consumedEvents.isEmpty()) {
                consumer.commitSync();
                log.info("✅ [MANUAL-BATCH] Committed offsets for {} consumed events", consumedEvents.size());
            }

            return ManualBatchResponse.builder()
                                      .batchOfEvents(consumedEvents)
                                      .numberOfMessagesLeft(totalMessagesLeft)
                                      .hasMoreMessages(totalMessagesLeft > 0)
                                      .batchSize(consumedEvents.size())
                                      .topicName(TOPIC_NAME)
                                      .totalProcessed(consumedEvents.size())
                                      .build();

        } catch (Exception e) {
            log.error("❌ [MANUAL-BATCH] Error during manual consumption: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to consume events: " + e.getMessage());
        } finally {
            consumer.close();
            log.info("🔒 [MANUAL-BATCH] Consumer closed");
        }
    }

    // ✅ FIX 5: Create all partitions list
    private List<TopicPartition> createAllPartitions() {
        List<TopicPartition> partitions = new ArrayList<>();
        for (int i = 0; i < DEFAULT_PARTITION_COUNT; i++) {
            partitions.add(new TopicPartition(TOPIC_NAME, i));
        }
        return partitions;
    }

    private void processRecords(ConsumerRecords<String, Object> records,
            List<ManualBatchEvent> consumedEvents,
            int maxEvents) {
        for (ConsumerRecord<String, Object> record : records) {
            if (consumedEvents.size() >= maxEvents) {
                break;
            }

            ManualBatchEvent event = convertToManualBatchEvent(record);
            consumedEvents.add(event);

            log.debug("📦 [MANUAL-BATCH] Consumed event from partition {}: {}",
                    record.partition(), event.getEventId());
        }
    }

    private KafkaConsumer<String, Object> createManualConsumer() {
        return (KafkaConsumer<String, Object>) consumerFactory.createConsumer(
                CONSUMER_GROUP,
                UUID.randomUUID().toString()
        );
    }

    private ManualBatchEvent convertToManualBatchEvent(ConsumerRecord<String, Object> record) {
        Object value = record.value();

        return ManualBatchEvent.builder()
                               .eventId(UUID.randomUUID().toString())
                               .eventType("MANUAL_BATCH")
                               .data(value != null ? value.toString() : "null")
                               .timestamp(java.time.LocalDateTime.now())
                               .source("manual-batch-topic")
                               .partition(record.partition())
                               .build();
    }

    // ✅ FIX 6: Calculate messages left for ALL partitions
    private long calculateAllPartitionsMessagesLeft(KafkaConsumer<String, Object> consumer,
            Map<TopicPartition, Long> endPositions) {
        try {
            List<TopicPartition> allPartitions = createAllPartitions();

            // Get current end offsets
            var currentEndOffsets = consumer.endOffsets(allPartitions);
            log.info("🔍 [MANUAL-BATCH] Current end offsets: {}", currentEndOffsets);

            long totalMessagesLeft = 0;

            for (TopicPartition partition : allPartitions) {
                long endOffset = currentEndOffsets.getOrDefault(partition, 0L);
                long currentPosition;

                try {
                    currentPosition = consumer.position(partition);
                } catch (Exception e) {
                    currentPosition = 0L;
                    log.debug("⚠️ [MANUAL-BATCH] Could not get position for partition {}, using 0",
                            partition.partition());
                }

                long messagesLeftInPartition = endOffset - currentPosition;
                totalMessagesLeft += messagesLeftInPartition;

                log.info("📊 [MANUAL-BATCH] Partition {}: current={}, end={}, left={}",
                        partition.partition(), currentPosition, endOffset, messagesLeftInPartition);
            }

            log.info("🔍 [MANUAL-BATCH] Total messages left across all partitions: {}", totalMessagesLeft);
            return totalMessagesLeft;

        } catch (Exception e) {
            log.error("❌ [MANUAL-BATCH] Error calculating messages left: {}", e.getMessage(), e);
            return -1;
        }
    }

    // ✅ FIX 7: Alternative method using AdminClient for accurate count
    private long calculateMessagesLeftUsingAdmin() {
        // This would use KafkaAdmin to get accurate partition info
        // Implementation depends on if you want to inject KafkaAdmin
        return -1; // Placeholder
    }
}
