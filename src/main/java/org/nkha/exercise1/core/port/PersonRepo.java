package org.nkha.exercise1.core.port;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import org.nkha.exercise1.core.domain.Person;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

@Repository
public interface PersonRepo extends JpaRepository<Person, Long> {
    Optional<Person> findByTaxNumber(String taxNumber);

    @Query("SELECT p FROM Person p WHERE (p.firstName LIKE :prefix% OR p.lastName LIKE :prefix%) AND p.dateOfBirth < :dateBefore")
    List<Person> findByNameStartingWithAndDateOfBirthBefore(
            @Param("prefix") String prefix,
            @Param("dateBefore") LocalDate dateBefore
    );
}
