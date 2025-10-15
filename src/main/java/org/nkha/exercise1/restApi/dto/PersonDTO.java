package org.nkha.exercise1.restApi.dto;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.Period;
import lombok.Data;
import org.nkha.exercise1.core.domain.Person;

@Data
public class PersonDTO {
    private Long id;

    private String firstName;

    private String lastName;

    private String taxNumber;

    private int age;

    private BigDecimal taxDebt;

    public PersonDTO(Person person) {
        this.id = person.getId();
        this.firstName = person.getFirstName();
        this.lastName = person.getLastName();
        this.taxNumber = person.getTaxNumber();
        this.age = calculateAge(person.getDateOfBirth());
        this.taxDebt = person.getTaxDebt() != null ? person.getTaxDebt() : BigDecimal.ZERO;
    }

    private int calculateAge(LocalDate dateOfBirth) {
        return Period.between(dateOfBirth, LocalDate.now()).getYears();
    }
}
