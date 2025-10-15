package org.nkha.exercise1.adapter.inbound;

import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.core.port.PersonRepo;
import org.nkha.exercise1.event.PersonEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PersonBatchConsumerBlocking {
    private final PersonRepo personRepo;

    @KafkaListener(
            topics = "person-events-batch-blocking",
            groupId = "person-batch-blocking-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    @Transactional
    public void handlePersonEventBatchBlocking(List<PersonEvent> events, Acknowledgment acknowledgment) {

        log.info("🎯 [BATCH-BLOCKING] Processing {} dependent events", events.size());

        try {
            for (int i = 0; i < events.size(); i++) {
                PersonEvent event = events.get(i);

                log.info("🎯 [BATCH-BLOCKING] Processing event {}/{}: {}",
                        i + 1, events.size(), event.getEventType());

                processPersonEventDependent(event, i);

                log.info("✅ [BATCH-BLOCKING] Event {}/{} successful", i + 1, events.size());
            }

            acknowledgment.acknowledge();
            log.info("✅ [BATCH-BLOCKING] All events successful - acknowledged batch");

        } catch (Exception e) {
            log.error("❌ [BATCH-BLOCKING] Batch failed due to: {} - Will retry entire batch", e.getMessage());

            throw e;
        }
    }

    private void processPersonEventDependent(PersonEvent event, int index) {
        if (index > 0 && event.getEventType().equals("CREATE")) {
            String previousTaxNumber = "BATCH" + String.format("%06d", index - 1);
            if (!personRepo.findByTaxNumber(previousTaxNumber).isPresent()) {
                throw new RuntimeException("Dependent event failed: Previous person not found");
            }
        }

        switch (event.getEventType()) {
            case "CREATE":
                handleCreateEvent(event.getPerson());
                break;
            case "ERROR_TEST":
                throw new RuntimeException("Simulated blocking error for event " + index);
            default:
                throw new IllegalArgumentException("Unknown event type: " + event.getEventType());
        }
    }

    private void handleCreateEvent(Person person) {
        if (personRepo.findByTaxNumber(person.getTaxNumber()).isPresent()) {
            log.info("Person already exists, skipping: {}", person.getTaxNumber());
            return;
        }

        Person savedPerson = personRepo.save(person);
        log.debug("Created person: ID={}, TaxNumber={}", savedPerson.getId(), savedPerson.getTaxNumber());
    }
}

