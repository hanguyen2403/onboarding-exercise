package org.nkha.exercise1.core.service;

import java.time.LocalDate;
import java.util.List;
import java.util.stream.Collectors;
import org.nkha.exercise1.adapter.outbound.PersonProducer;
import org.nkha.exercise1.core.domain.Person;
import org.nkha.exercise1.core.port.PersonRepo;
import org.nkha.exercise1.restApi.dto.PersonDTO;
import org.springframework.stereotype.Service;

@Service
public class PersonService {
    private final PersonRepo personRepo;

    private final PersonProducer eventProducer;

    public PersonService(PersonRepo personRepo, PersonProducer eventProducer) {
        this.personRepo = personRepo;
        this.eventProducer = eventProducer;
    }

    public List<PersonDTO> getAllPersons() {
        List<Person> persons = personRepo.findAll();
        return persons.stream()
                      .map(PersonDTO::new)
                      .collect(Collectors.toList());
    }

    public PersonDTO getPersonByTaxNumber(String taxNumber) {
        if (taxNumber == null || taxNumber.trim().isEmpty()) {
            throw new IllegalArgumentException("Tax number cannot be null or empty");
        }
        Person person = personRepo.findByTaxNumber(taxNumber)
                                  .orElseThrow(() -> new RuntimeException("Person not found with tax ID: " + taxNumber));
        if (person != null) {
            return new PersonDTO(person);
        }
        return null;
    }


    public List<PersonDTO> findByNameStartingWithMiAndOlderThan30() {
        LocalDate dateFor30YearsOld = LocalDate.now().minusYears(30);
        List<Person> persons = personRepo.findByNameStartingWithAndDateOfBirthBefore("Mi", dateFor30YearsOld);
        return persons.stream()
                      .map(PersonDTO::new)
                      .collect(Collectors.toList());
    }

    public String createPerson(Person person) {
        try {
            eventProducer.sendCreateEvent(person);
            return "Person creation event sent successfully. Processing asynchronously.";
        } catch (IllegalArgumentException e) {
            return "Validation failed: " + e.getMessage();
        } catch (Exception e) {
            return "Failed to send person creation event: " + e.getMessage();
        }
    }

    public String updatePerson(Long id, Person person) {
        person.setId(id);
        eventProducer.sendUpdateEvent(id, person);
        return "Person update event sent successfully";
    }

    public String deletePerson(Long id) {
        eventProducer.sendDeleteEvent(id);
        return "Person delete event sent successfully";
    }
}
