package org.nkha.exercise1.adapter.outbound;

import java.time.LocalDateTime;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.event.PersonEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class PersonProducer {
    private static final String TOPIC = "person-events";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendCreateEvent(Person person) {
        try {
            PersonEvent event = new PersonEvent(
                    "CREATE",
                    person,
                    null,
                    LocalDateTime.now()
            );

            kafkaTemplate.send(TOPIC, event);
            log.info("📤 Sent CREATE event for person: {} {}",
                    person.getFirstName(), person.getLastName());

        } catch (Exception e) {
            log.error("❌ Failed to send CREATE event for person: {}, error: {}",
                    person.getFirstName(), e.getMessage());
            throw new RuntimeException("Failed to send event to Kafka: " + e.getMessage());
        }
    }

    public void sendUpdateEvent(Long id, Person person) {
        PersonEvent event = new PersonEvent(
                "UPDATE",
                person,
                id,
                LocalDateTime.now()
        );

        kafkaTemplate.send(TOPIC, event);
        log.info("Sent UPDATE event for person ID: {}", id);
    }

    public void sendDeleteEvent(Long id) {
        PersonEvent event = new PersonEvent(
                "DELETE",
                null,
                id,
                LocalDateTime.now()
        );

        kafkaTemplate.send(TOPIC, event);
        log.info("Sent DELETE event for person ID: {}", id);
    }
}

