package org.nkha.exercise1.event.TaxCalculation;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaxCalculationEventProducer {
    private static final String TOPIC = "tax.calculation";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendTaxCalculationEvent(String taxNumber, BigDecimal amount, String calculationType) {
        TaxCalculationEvent event = TaxCalculationEvent.builder()
                                                       .taxNumber(taxNumber)
                                                       .amount(amount)
                                                       .calculationType(calculationType)
                                                       .timestamp(LocalDateTime.now())
                                                       .build();

        kafkaTemplate.send(TOPIC, event);
        log.info("Sent tax calculation event for taxNumber: {}, amount: {}", taxNumber, amount);
    }
}

