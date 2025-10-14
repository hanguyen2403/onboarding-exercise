package org.nkha.exercise1.controller;

import java.time.LocalDateTime;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.dto.ManualBatchResponse;
import org.nkha.exercise1.event.ManualTopic.ManualBatchEvent;
import org.nkha.exercise1.service.ManualBatchConsumerService;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/manual-batch")
@RequiredArgsConstructor
@Slf4j
public class ManualBatchController {

    private final ManualBatchConsumerService manualBatchConsumerService;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * Consume events manually from manual-batch-topic
     *
     * @param maxEvents Maximum number of events to consume (default: 10)
     * @return ManualBatchResponse với 3 required fields
     */
    @GetMapping("/consume")
    public ResponseEntity<ManualBatchResponse> consumeEvents(
            @RequestParam(required = false) Integer maxEvents) {

        try {
            ManualBatchResponse response = manualBatchConsumerService.consumeEvents(maxEvents);

            if (response.getBatchOfEvents().isEmpty()) {
                return ResponseEntity.noContent().build();
            }

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * Send test events to manual-batch-topic for testing
     *
     * @param count     Number of events to send
     * @param partition Target partition (0, 1, or 2). If null, round-robin
     * @return Success message
     */
    @PostMapping("/send-test-events/{count}")
    public ResponseEntity<String> sendTestEvents(
            @PathVariable int count,
            @RequestParam(required = false) Integer partition) {

        try {
            int successCount = 0;

            for (int i = 0; i < count; i++) {
                ManualBatchEvent event = ManualBatchEvent.builder()
                                                         .eventId(UUID.randomUUID().toString())
                                                         .eventType("TEST_EVENT")
                                                         .data("Test data " + i)
                                                         .timestamp(LocalDateTime.now())
                                                         .source("manual-test")
                                                         .partition(partition)
                                                         .build();

                try {
                    if (partition != null) {
                        // Validate partition
                        if (partition < 0 || partition > 2) {
                            return ResponseEntity.badRequest()
                                                 .body("Invalid partition: " + partition + ". Must be 0, 1, or 2");
                        }
                        // ✅ FIX: Wait for send completion
                        kafkaTemplate.send("manual-batch-topic", partition, null, event).get();
                    } else {
                        // ✅ FIX: Wait for send completion
                        kafkaTemplate.send("manual-batch-topic", event).get();
                    }
                    successCount++;
                } catch (Exception e) {
                    log.error("Failed to send event {}: {}", i, e.getMessage());
                }
            }

            return ResponseEntity.ok(String.format(
                    "Sent %d/%d test events to manual-batch-topic%s",
                    successCount, count,
                    partition != null ? " (partition " + partition + ")" : " (round-robin)"
            ));

        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Failed to send events: " + e.getMessage());
        }
    }


    @GetMapping("/topic-info")
    public ResponseEntity<String> getTopicInfo() {
        return ResponseEntity.ok("Topic: manual-batch-topic, Partitions: 3, Consumer Group: manual-batch-consumer-group");
    }
}
