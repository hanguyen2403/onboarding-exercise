package org.nkha.exercise1.event.ManualTopic;

import java.time.LocalDateTime;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class ManualBatchEvent {
    private String eventId;

    private String eventType;

    private String data;

    private LocalDateTime timestamp;

    private String source;

    private Integer partition; // Để track partition nào
}

