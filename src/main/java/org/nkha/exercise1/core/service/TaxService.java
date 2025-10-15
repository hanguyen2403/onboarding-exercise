package org.nkha.exercise1.core.service;

import java.math.BigDecimal;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.core.port.PersonRepo;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class TaxService {

    private final PersonRepo personRepo;

    @Transactional
    public void addTaxDebt(String taxid, BigDecimal amount) {
        if (taxid == null || taxid.trim().isEmpty()) {
            throw new IllegalArgumentException("Tax ID cannot be null or empty");
        }

        if (amount == null || amount.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("Tax amount cannot be null or negative");
        }

        Person person = personRepo.findByTaxNumber(taxid)
                                  .orElseThrow(() -> new RuntimeException("Person not found with tax ID: " + taxid));

        BigDecimal currentDebt = person.getTaxDebt() != null ? person.getTaxDebt() : BigDecimal.ZERO;
        BigDecimal newDebt = currentDebt.add(amount);

        person.setTaxDebt(newDebt);
        personRepo.save(person);

        log.info("✅ Updated tax debt for person {} {} (taxID: {}): {} + {} = {}",
                person.getFirstName(), person.getLastName(), taxid,
                currentDebt, amount, newDebt);
    }

    public BigDecimal getTaxDebt(String taxid) {
        Person person = personRepo.findByTaxNumber(taxid)
                                  .orElseThrow(() -> new RuntimeException("Person not found with tax ID: " + taxid));

        return person.getTaxDebt() != null ? person.getTaxDebt() : BigDecimal.ZERO;
    }
}
