package org.nkha.exercise1.restApi.api;

import java.time.LocalDate;
import java.time.LocalDateTime;
import lombok.RequiredArgsConstructor;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.event.PersonEvent;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/kafka-test")
@RequiredArgsConstructor
public class KafkaTestController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    // Test single record with non-blocking retry
    @PostMapping("/single/{count}")
    public ResponseEntity<String> testSingleRecordRetry(@PathVariable int count) {
        for (int i = 0; i < count; i++) {
            Person person = createTestPerson(i, "Single");

            // Every 3rd event will be error test
            String eventType = (i % 3 == 2) ? "ERROR_TEST" : "CREATE";

            PersonEvent event = PersonEvent.builder()
                                           .eventType(eventType)
                                           .person(person)
                                           .timestamp(LocalDateTime.now())
                                           .build();

            kafkaTemplate.send("person-events", event);
        }

        return ResponseEntity.ok("Sent " + count + " single events (every 3rd will fail and retry non-blocking)");
    }

    // Test batch processing with individual event isolation
    @PostMapping("/batch/{batchSize}")
    public ResponseEntity<String> testBatchWithIsolation(@PathVariable int batchSize) {
        for (int i = 0; i < batchSize; i++) {
            Person person = createTestPerson(i, "Batch");

            // Every 3rd event will be error test
            String eventType = (i % 3 == 2) ? "ERROR_TEST" : "CREATE";

            PersonEvent event = PersonEvent.builder()
                                           .eventType(eventType)
                                           .person(person)
                                           .timestamp(LocalDateTime.now())
                                           .build();

            kafkaTemplate.send("person-events-batch", event);
        }

        return ResponseEntity.ok("Sent " + batchSize + " batch events (every 3rd will fail and retry individually)");
    }

    // Test mixed scenario
    @PostMapping("/mixed/{count}")
    public ResponseEntity<String> testMixedScenario(@PathVariable int count) {
        int singleCount = 0;
        int batchCount = 0;

        for (int i = 0; i < count; i++) {
            Person person = createTestPerson(i, "Mixed");
            String eventType = (i % 4 == 3) ? "ERROR_TEST" : "CREATE";

            PersonEvent event = PersonEvent.builder()
                                           .eventType(eventType)
                                           .person(person)
                                           .timestamp(LocalDateTime.now())
                                           .build();

            // Send to different topics alternately
            if (i % 2 == 0) {
                kafkaTemplate.send("person-events", event); // Single processing
                singleCount++;
            } else {
                kafkaTemplate.send("person-events-batch", event); // Batch processing
                batchCount++;
            }
        }

        return ResponseEntity.ok("Sent " + count + " mixed events: " + singleCount + " single, " + batchCount + " batch");
    }

    private Person createTestPerson(int i, String prefix) {
        Person person = new Person();
        person.setFirstName(prefix + "Test" + i);
        person.setLastName("User" + i);
        person.setTaxNumber(prefix.toUpperCase() + String.format("%06d", i));
        person.setDateOfBirth(LocalDate.of(1990, 1, 1));
        return person;
    }
}
