package org.nkha.exercise1.event.Person;

import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.model.Person;
import org.nkha.exercise1.repo.PersonRepo;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class PersonEventBatchConsumerBlocking {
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
            // BLOCKING + DEPENDENT: Tất cả events phải thành công
            for (int i = 0; i < events.size(); i++) {
                PersonEvent event = events.get(i);

                log.info("🎯 [BATCH-BLOCKING] Processing event {}/{}: {}",
                        i + 1, events.size(), event.getEventType());

                // Nếu 1 event fail → cả batch fail
                processPersonEventDependent(event, i);

                log.info("✅ [BATCH-BLOCKING] Event {}/{} successful", i + 1, events.size());
            }

            // Tất cả thành công → Acknowledge
            acknowledgment.acknowledge();
            log.info("✅ [BATCH-BLOCKING] All events successful - acknowledged batch");

        } catch (Exception e) {
            // 1 event fail → Cả batch fail → Không acknowledge → Toàn bộ retry
            log.error("❌ [BATCH-BLOCKING] Batch failed due to: {} - Will retry entire batch", e.getMessage());

            // Không acknowledge → Kafka sẽ retry toàn bộ batch (BLOCKING)
            throw e;
        }
    }

    private void processPersonEventDependent(PersonEvent event, int index) {
        // Simulate dependency: Event phụ thuộc vào events trước đó
        if (index > 0 && event.getEventType().equals("CREATE")) {
            // Check if previous person exists (dependency)
            String previousTaxNumber = "BATCH" + String.format("%06d", index - 1);
            if (!personRepo.findByTaxNumber(previousTaxNumber).isPresent()) {
                throw new RuntimeException("Dependent event failed: Previous person not found");
            }
        }

        // Process event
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

