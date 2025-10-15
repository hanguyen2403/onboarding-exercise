package org.nkha.exercise1.event;

import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.nkha.exercise1.core.domain.Person;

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
