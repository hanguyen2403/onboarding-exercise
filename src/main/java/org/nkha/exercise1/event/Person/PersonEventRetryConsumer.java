package org.nkha.exercise1.event.Person;

import java.time.LocalDateTime;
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
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PersonEventRetryConsumer {
    private final PersonRepo personRepo;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = "person-events-individual-retry",
            groupId = "person-individual-retry-group",
            containerFactory = "retryKafkaListenerContainerFactory"
    )
    @Transactional
    public void handlePersonEventRetry(PersonEventRetry retryEvent,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        PersonEvent originalEvent = retryEvent.getOriginalEvent();

        log.info("🔄 [RETRY-INDIVIDUAL] Processing individual retry {}/{}: {} from topic: {}, partition: {}, offset: {}",
                retryEvent.getRetryCount(), retryEvent.getMaxRetries(),
                originalEvent.getEventType(), topic, partition, offset);

        try {
            // Add exponential backoff delay
            long delayMs = calculateRetryDelay(retryEvent.getRetryCount());
            if (delayMs > 0) {
                Thread.sleep(delayMs);
            }

            // Process the original event with retry logic
            processPersonEventRetry(originalEvent, retryEvent.getRetryCount());

            // Success - acknowledge
            acknowledgment.acknowledge();
            log.info("✅ [RETRY-INDIVIDUAL] Successfully processed retry {}/{}: {}",
                    retryEvent.getRetryCount(), retryEvent.getMaxRetries(), originalEvent.getEventType());

        } catch (Exception e) {
            log.error("❌ [RETRY-INDIVIDUAL] Failed retry {}/{}: {}, error: {}",
                    retryEvent.getRetryCount(), retryEvent.getMaxRetries(),
                    originalEvent.getEventType(), e.getMessage());

            // Check if we should retry again or send to DLT
            if (retryEvent.getRetryCount() < retryEvent.getMaxRetries()) {
                // Send to retry topic again with incremented count
                sendToNextRetry(retryEvent, e.getMessage());
            } else {
                // Max retries reached - send to DLT
                sendToDeadLetterTopic(retryEvent, e.getMessage());
            }

            // Always acknowledge current message to avoid reprocessing
            acknowledgment.acknowledge();
        }
    }

    private void processPersonEventRetry(PersonEvent event, int retryCount) {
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
                // Simulate recovery on retry (70% success rate on retry)
                if (Math.random() < 0.7) {
                    log.info("🎲 [RETRY-INDIVIDUAL] Simulated recovery for ERROR_TEST on retry {}", retryCount);
                } else {
                    throw new RuntimeException("Simulated error still failing on retry " + retryCount);
                }
                break;
            default:
                throw new IllegalArgumentException("Unknown event type: " + event.getEventType());
        }
    }

    private void sendToNextRetry(PersonEventRetry retryEvent, String errorMessage) {
        PersonEventRetry nextRetry = PersonEventRetry.builder()
                                                     .originalEvent(retryEvent.getOriginalEvent())
                                                     .originalTopic(retryEvent.getOriginalTopic())
                                                     .originalPartition(retryEvent.getOriginalPartition())
                                                     .originalOffset(retryEvent.getOriginalOffset())
                                                     .errorMessage(errorMessage)
                                                     .retryCount(retryEvent.getRetryCount() + 1)
                                                     .maxRetries(retryEvent.getMaxRetries())
                                                     .retryTimestamp(LocalDateTime.now())
                                                     .originalTimestamp(retryEvent.getOriginalTimestamp())
                                                     .build();

        kafkaTemplate.send("person-events-individual-retry", nextRetry);
        log.info("📤 [RETRY-INDIVIDUAL] Scheduled next retry {}/{}: {}",
                nextRetry.getRetryCount(), nextRetry.getMaxRetries(),
                retryEvent.getOriginalEvent().getEventType());
    }

    private void sendToDeadLetterTopic(PersonEventRetry retryEvent, String errorMessage) {
        kafkaTemplate.send("person-events-individual-dlt", retryEvent);
        log.error("🚨 [RETRY-INDIVIDUAL] Sent to DLT after {} retries: {}, final error: {}",
                retryEvent.getMaxRetries(), retryEvent.getOriginalEvent().getEventType(), errorMessage);
    }

    private long calculateRetryDelay(int retryCount) {
        // Exponential backoff: 1s, 2s, 4s
        return (long) Math.pow(2, retryCount - 1) * 1000;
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
}

