package org.nkha.exercise1.event.Person;

import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.nkha.exercise1.model.Person;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class PersonEvent {
    private String eventType; // CREATE, UPDATE, DELETE

    private Person person;

    private Long personId;

    private LocalDateTime timestamp;
}
