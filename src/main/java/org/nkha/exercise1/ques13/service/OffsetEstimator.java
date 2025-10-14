package org.nkha.exercise1.ques13.service;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

@Service
public class OffsetEstimator {

    private final ConsumerFactory<String, String> consumerFactory;

    private final AdminClient adminClient;

    public OffsetEstimator(ConsumerFactory<String, String> consumerFactory, AdminClient adminClient) {
        this.consumerFactory = consumerFactory;
        this.adminClient = adminClient;
    }

    public long estimateRemainingMessages(String topic, String groupId) {
        System.out.printf("🔍 Estimating remaining messages: topic=%s, group=%s%n", topic, groupId);

        try (Consumer<String, String> consumer = consumerFactory.createConsumer(groupId, "offset-estimator-" + System.currentTimeMillis())) {

            Collection<TopicPartition> partitions = consumer.partitionsFor(topic)
                                                            .stream()
                                                            .map(partitionInfo -> new TopicPartition(topic, partitionInfo.partition()))
                                                            .collect(Collectors.toList());

            if (partitions.isEmpty()) {
                System.out.println("⚠️ No partitions found for topic: " + topic);
                return 0;
            }

            System.out.printf("📊 Found %d partitions: %s%n", partitions.size(),
                    partitions.stream().map(tp -> tp.partition()).collect(Collectors.toList()));

            // ✅ IMPORTANT: Assign partitions để có thể query offsets
            consumer.assign(partitions);

            Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            long totalRemaining = 0;
            System.out.println("📈 Partition analysis:");

            for (TopicPartition partition : partitions) {
                long endOffset = endOffsets.getOrDefault(partition, 0L);
                long committedOffset = committed.get(partition) != null ?
                        committed.get(partition).offset() : 0L;

                long remaining = Math.max(0, endOffset - committedOffset);
                totalRemaining += remaining;

                System.out.printf("   Partition %d: end=%d, committed=%d, remaining=%d%n",
                        partition.partition(), endOffset, committedOffset, remaining);
            }

            System.out.printf("📊 Total remaining messages: %d%n", totalRemaining);
            return totalRemaining;

        } catch (Exception e) {
            System.err.printf("❌ Failed to estimate remaining messages: %s%n", e.getMessage());
            e.printStackTrace();
            // ✅ Return 0 instead of throwing để không crash app
            return 0;
        }
    }
}
