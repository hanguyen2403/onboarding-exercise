package org.nkha.exercise1.core.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import java.math.BigDecimal;
import java.time.LocalDate;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Entity
public class Person {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String firstName;

    private String lastName;

    private LocalDate dateOfBirth;

    @Column(unique = true, updatable = false)
    private String taxNumber;

    @Column(precision = 19, scale = 2)
    private BigDecimal taxDebt = BigDecimal.ZERO;

    public Person(String firstName, String lastName, LocalDate dateOfBirth, String taxNumber) {
        this.firstName = firstName;
        this.lastName = lastName;
        this.dateOfBirth = dateOfBirth;
        this.taxNumber = taxNumber;
        this.taxDebt = BigDecimal.ZERO;
    }
}
