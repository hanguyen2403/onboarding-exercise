package org.nkha.exercise1.adapter.inbound;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.service.TaxService;
import org.nkha.exercise1.event.TaxCalculationEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class TaxCalculationConsumer {

    private final TaxService taxService;

    @KafkaListener(topics = "tax.calculation", groupId = "person-tax-service-group")
    public void handleTaxCalculationEvent(TaxCalculationEvent event) {
        log.info("Received TaxCalculationEvent: taxNumber={}, amount={}, type={}, timestamp={}",
                event.getTaxNumber(), event.getAmount(), event.getCalculationType(), event.getTimestamp());

        try {
            taxService.addTaxDebt(event.getTaxNumber(), event.getAmount());
            log.info("Successfully added tax debt: {} for taxNumber: {} (type: {})",
                    event.getAmount(), event.getTaxNumber(), event.getCalculationType());
        } catch (Exception e) {
            log.error("Error processing TaxCalculationEvent for taxNumber: {}, error: {}",
                    event.getTaxNumber(), e.getMessage());
        }
    }
}

