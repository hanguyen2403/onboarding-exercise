package org.nkha.exercise1.event;

import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.event.Person.PersonEvent;
import org.nkha.exercise1.event.Person.PersonEventRetry;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class DeadLetterTopicHandler {

    // Single record DLT
    @KafkaListener(topics = "person-events-dlt", groupId = "person-dlt-group")
    public void handlePersonEventDlt(@Payload PersonEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(value = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String exceptionMessage) {

        log.error("🚨 [DLT-SINGLE] PersonEvent sent to DLT: eventType={}, topic={}, error={}",
                event.getEventType(), topic, exceptionMessage);

        handleFailedPersonEvent(event, exceptionMessage, "SINGLE");
    }

    // Individual retry DLT
    @KafkaListener(topics = "person-events-individual-dlt", groupId = "person-individual-dlt-group")
    public void handlePersonEventIndividualDlt(@Payload PersonEventRetry retryEvent,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        log.error("🚨 [DLT-INDIVIDUAL] PersonEventRetry sent to DLT after {} retries: eventType={}, topic={}, final error={}",
                retryEvent.getMaxRetries(), retryEvent.getOriginalEvent().getEventType(), topic, retryEvent.getErrorMessage());

        handleFailedPersonEvent(retryEvent.getOriginalEvent(), retryEvent.getErrorMessage(), "INDIVIDUAL");
    }

    private void handleFailedPersonEvent(PersonEvent event, String errorMessage, String source) {
        log.error("🚨 [DLT-{}] Handling failed PersonEvent: eventType={}, error={}", source, event.getEventType(), errorMessage);

        // Implement failure handling logic:
        // 1. Save to database for manual review
        // 2. Send alert to monitoring system
        // 3. Create support ticket
        // 4. Send notification to admin
    }
}
