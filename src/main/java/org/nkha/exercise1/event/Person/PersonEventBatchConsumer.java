package org.nkha.exercise1.event.Person;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.model.Person;
import org.nkha.exercise1.repo.PersonRepo;
import org.springframework.beans.BeanUtils;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PersonEventBatchConsumer {
    private final PersonRepo personRepo;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = "person-events-batch",
            groupId = "person-batch-service-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void handlePersonEventBatch(List<PersonEvent> events,
            @Header(KafkaHeaders.RECEIVED_TOPIC) List<String> topics,
            @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
            @Header(KafkaHeaders.OFFSET) List<Long> offsets,
            Acknowledgment acknowledgment) {

        log.info("🎯 [BATCH-ISOLATED] Processing {} PersonEvents with individual isolation", events.size());

        List<EventResult> results = new ArrayList<>();

        // Process each event individually in separate transactions
        for (int i = 0; i < events.size(); i++) {
            PersonEvent event = events.get(i);
            String topic = topics.get(i);
            Integer partition = partitions.get(i);
            Long offset = offsets.get(i);

            EventResult result = processEventIndividually(event, topic, partition, offset, i);
            results.add(result);
        }

        // Handle batch results
        handleBatchResults(results, acknowledgment);
    }

    /**
     * Process individual event in separate transaction to isolate failures
     */
    private EventResult processEventIndividually(PersonEvent event, String topic, Integer partition, Long offset, int index) {
        try {
            log.info("🎯 [BATCH-ISOLATED] Processing event {}: {} from topic: {}, partition: {}, offset: {}",
                    index + 1, event.getEventType(), topic, partition, offset);

            // Process in separate transaction
            processPersonEventIsolated(event, index);

            log.info("✅ [BATCH-ISOLATED] Successfully processed event {}: {}", index + 1, event.getEventType());
            return new EventResult(event, topic, partition, offset, index, true, null);

        } catch (Exception e) {
            log.error("❌ [BATCH-ISOLATED] Failed to process event {}: {}, error: {}",
                    index + 1, event.getEventType(), e.getMessage());
            return new EventResult(event, topic, partition, offset, index, false, e.getMessage());
        }
    }

    /**
     * Process event in separate transaction for isolation
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void processPersonEventIsolated(PersonEvent event, int index) {
        // Simulate controlled failures for testing
        if (shouldSimulateError(event, index)) {
            throw new RuntimeException("Simulated batch error for event index: " + index);
        }

        switch (event.getEventType()) {
            case "CREATE":
                handleCreateEvent(event.getPerson());
                break;
            case "UPDATE":
                handleUpdateEvent(event.getPersonId(), event.getPerson());
                break;
            case "DELETE":
                handleDeleteEvent(event.getPersonId());
                break;
            case "ERROR_TEST":
                throw new RuntimeException("Simulated error for testing batch isolation");
            default:
                throw new IllegalArgumentException("Unknown event type: " + event.getEventType());
        }
    }

    private boolean shouldSimulateError(PersonEvent event, int index) {
        // Simulate error for every 3rd event or ERROR_TEST events
        return (index % 3 == 2) || "ERROR_TEST".equals(event.getEventType());
    }

    /**
     * Handle batch processing results
     */
    private void handleBatchResults(List<EventResult> results, Acknowledgment acknowledgment) {
        List<EventResult> successfulEvents = new ArrayList<>();
        List<EventResult> failedEvents = new ArrayList<>();

        for (EventResult result : results) {
            if (result.isSuccess()) {
                successfulEvents.add(result);
            } else {
                failedEvents.add(result);
            }
        }

        log.info("🎯 [BATCH-ISOLATED] Batch processing completed: {} successful, {} failed",
                successfulEvents.size(), failedEvents.size());

        // Always acknowledge the batch (successful events are already committed)
        acknowledgment.acknowledge();
        log.info("✅ [BATCH-ISOLATED] Acknowledged batch with {} successful events", successfulEvents.size());

        // Send ONLY failed events to individual retry topics
        for (EventResult failedResult : failedEvents) {
            sendFailedEventToIndividualRetry(failedResult);
        }

        if (!failedEvents.isEmpty()) {
            log.info("📤 [BATCH-ISOLATED] Sent {} failed events to individual retry topics", failedEvents.size());
        }
    }

    /**
     * Send individual failed event to retry topic
     */
    private void sendFailedEventToIndividualRetry(EventResult failedResult) {
        try {
            PersonEventRetry retryEvent = PersonEventRetry.builder()
                                                          .originalEvent(failedResult.getEvent())
                                                          .originalTopic(failedResult.getTopic())
                                                          .originalPartition(failedResult.getPartition())
                                                          .originalOffset(failedResult.getOffset())
                                                          .errorMessage(failedResult.getErrorMessage())
                                                          .retryCount(1) // First retry
                                                          .maxRetries(3)
                                                          .retryTimestamp(LocalDateTime.now())
                                                          .originalTimestamp(failedResult.getEvent().getTimestamp())
                                                          .build();

            // Send to individual retry topic
            kafkaTemplate.send("person-events-individual-retry", retryEvent);

            log.info("📤 [RETRY-INDIVIDUAL] Sent failed event to individual retry: eventType={}, error={}",
                    failedResult.getEvent().getEventType(), failedResult.getErrorMessage());

        } catch (Exception e) {
            log.error("❌ [RETRY-INDIVIDUAL] Failed to send event to retry topic: {}", e.getMessage());
        }
    }

    private void handleCreateEvent(Person person) {
        if (person == null) {
            throw new IllegalArgumentException("Person cannot be null for CREATE event");
        }
        Person savedPerson = personRepo.save(person);
        log.debug("Created person: ID={}, Name={} {}",
                savedPerson.getId(), savedPerson.getFirstName(), savedPerson.getLastName());
    }

    private void handleUpdateEvent(Long id, Person person) {
        if (id == null) {
            throw new IllegalArgumentException("Person ID cannot be null for UPDATE event");
        }
        personRepo.findById(id)
                  .map(existingPerson -> {
                      BeanUtils.copyProperties(person, existingPerson, "id", "taxNumber", "taxDebt");
                      return personRepo.save(existingPerson);
                  })
                  .orElseThrow(() -> new RuntimeException("Person not found with id: " + id));
    }

    private void handleDeleteEvent(Long id) {
        if (id == null) {
            throw new IllegalArgumentException("Person ID cannot be null for DELETE event");
        }
        if (!personRepo.existsById(id)) {
            throw new RuntimeException("Person with ID " + id + " not found for deletion");
        }
        personRepo.deleteById(id);
    }


    // Helper class for tracking event results
    @lombok.Data
    @lombok.AllArgsConstructor
    private static class EventResult {
        private PersonEvent event;

        private String topic;

        private Integer partition;

        private Long offset;

        private int index;

        private boolean success;

        private String errorMessage;
    }
}
