package org.nkha.exercise1.event.Person;

import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class PersonEventRetry {
    private PersonEvent originalEvent;

    private String originalTopic;

    private Integer originalPartition;

    private Long originalOffset;

    private String errorMessage;

    private int retryCount;

    private int maxRetries;

    private LocalDateTime retryTimestamp;

    private LocalDateTime originalTimestamp;
}

