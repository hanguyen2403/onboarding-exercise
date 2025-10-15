package org.nkha.exercise1.adapter.inbound;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.core.port.PersonRepo;
import org.nkha.exercise1.event.PersonEvent;
import org.springframework.beans.BeanUtils;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PersonConsumer {
    private final PersonRepo personRepo;

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 2000, multiplier = 2.0), // 2s, 4s, 8s
            autoCreateTopics = "true",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            retryTopicSuffix = "-retry",
            dltTopicSuffix = "-dlt",
            include = {RuntimeException.class, IllegalArgumentException.class}
    )
    @KafkaListener(
            topics = "person-events",
            groupId = "person-service-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    @Transactional
    public void handlePersonEvent(PersonEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info("[SINGLE] Processing PersonEvent: {} from topic: {}, partition: {}, offset: {}",
                event.getEventType(), topic, partition, offset);

        try {
            processPersonEvent(event);

            // Manual acknowledgment after successful processing
            acknowledgment.acknowledge();
            log.info("[SINGLE] Successfully processed and acknowledged: {}", event.getEventType());

        } catch (Exception e) {
            log.error("[SINGLE] Error processing PersonEvent: {}, error: {}", event.getEventType(), e.getMessage());
            throw e;
        }
    }

    private void processPersonEvent(PersonEvent event) {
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
                throw new RuntimeException("Simulated error for single record retry testing");
            default:
                throw new IllegalArgumentException("Unknown event type: " + event.getEventType());
        }
    }

    private void handleCreateEvent(Person person) {
        if (person == null) {
            throw new IllegalArgumentException("Person cannot be null for CREATE event");
        }
        if (personRepo.findByTaxNumber(person.getTaxNumber()).isPresent()) {
            log.info("[NON-BLOCKING] Person with taxNumber {} already exists, skipping creation",
                    person.getTaxNumber());
            return;
        }
        Person savedPerson = personRepo.save(person);
        log.info("✅ Created person: ID={}, Name={} {}",
                savedPerson.getId(), savedPerson.getFirstName(), savedPerson.getLastName());
    }

    private void handleUpdateEvent(Long id, Person person) {
        if (id == null) {
            throw new IllegalArgumentException("Person ID cannot be null for UPDATE event");
        }
        personRepo.findById(id)
                  .map(existingPerson -> {
                      BeanUtils.copyProperties(person, existingPerson, "id", "taxNumber", "taxDebt");
                      Person updated = personRepo.save(existingPerson);
                      log.info("✅ Updated person: ID={}, Name={} {}",
                              updated.getId(), updated.getFirstName(), updated.getLastName());
                      return updated;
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
        log.info("✅ Deleted person with ID: {}", id);
    }
}

