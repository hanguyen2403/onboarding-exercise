package org.nkha.exercise1.restApi.api;

import jakarta.validation.Valid;
import java.math.BigDecimal;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.core.service.PersonService;
import org.nkha.exercise1.core.service.TaxService;
import org.nkha.exercise1.customeAnnotation.annotations.Audit;
import org.nkha.exercise1.customeAnnotation.aspect.AuditAspect;
import org.nkha.exercise1.restApi.dto.PersonDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/persons")
@Slf4j
public class PersonRestControl {
    private final PersonService personService;

    private final TaxService taxService;

    Logger logger = LoggerFactory.getLogger(AuditAspect.class);

    public PersonRestControl(PersonService personService, TaxService taxService) {
        this.personService = personService;
        this.taxService = taxService;
    }

    @PostMapping
    @Audit(eventType = "CREATE", description = "Create a new person")
    public ResponseEntity<String> createPerson(@Valid @RequestBody Person person) {
        String result = personService.createPerson(person);
        logger.info("Test create call");
        return ResponseEntity.accepted().body(result);
    }

    @Audit(eventType = "GET", description = "Get all persons")
    @GetMapping
    public ResponseEntity<List<PersonDTO>> getAllPersons() {
        List<PersonDTO> persons = personService.getAllPersons();
        return new ResponseEntity<>(persons, HttpStatus.OK);
    }

    @Audit(eventType = "GET", description = "Get person by tax number")
    @GetMapping("/tax/{taxNumber}")
    public ResponseEntity<PersonDTO> getPersonByTaxNumber(@PathVariable String taxNumber) {
        PersonDTO person = personService.getPersonByTaxNumber(taxNumber);
        if (person == null) {
            return new ResponseEntity<>(HttpStatus.NOT_FOUND);
        }
        return new ResponseEntity<>(person, HttpStatus.OK);
    }

    @Audit(eventType = "UPDATE", description = "Update a person by id")
    @PutMapping("/{id}")
    public ResponseEntity<String> updatePerson(@PathVariable Long id,
            @Valid @RequestBody Person person) {
        String result = personService.updatePerson(id, person);
        return ResponseEntity.accepted().body(result);
    }

    @Audit(eventType = "DELETE", description = "Delete a person by id")
    @DeleteMapping("/{id}")
    public ResponseEntity<String> deletePerson(@PathVariable Long id) {
        String result = personService.deletePerson(id);
        return ResponseEntity.accepted().body(result);
    }

    @Audit(eventType = "GET", description = "Get all persons with first or last name start by Mi and older than 30")
    @GetMapping("/mi-and-older-than-30")
    public ResponseEntity<List<PersonDTO>> getPersonsWithMiNameAndOlderThan30() {
        List<PersonDTO> persons = personService.findByNameStartingWithMiAndOlderThan30();
        if (persons.isEmpty()) {
            return new ResponseEntity<>(HttpStatus.NO_CONTENT);
        }
        return new ResponseEntity<>(persons, HttpStatus.OK);
    }

    @Audit(eventType = "GET", description = "Get tax debt by tax Id")
    @GetMapping("/{taxid}/tax-debt")
    public ResponseEntity<BigDecimal> getTaxDebt(@PathVariable String taxid) {
        try {
            BigDecimal taxDebt = taxService.getTaxDebt(taxid);
            return ResponseEntity.ok(taxDebt);
        } catch (RuntimeException e) {
            return ResponseEntity.notFound().build();
        }
    }

    @Audit(eventType = "UPDATE", description = "Add tax debt by tax Id")
    @PostMapping("/{taxid}/tax-debt")
    public ResponseEntity<String> addTaxDebt(
            @PathVariable String taxid,
            @RequestParam BigDecimal amount) {
        try {
            taxService.addTaxDebt(taxid, amount);
            return ResponseEntity.ok("Tax debt added successfully");
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(e.getMessage());
        } catch (RuntimeException e) {
            return ResponseEntity.notFound().build();
        }
    }
}
