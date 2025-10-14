package org.nkha.exercise1.event.TaxCalculation;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class TaxCalculationEvent {
    private String taxNumber;

    private BigDecimal amount;

    private String calculationType;

    private LocalDateTime timestamp;
}
