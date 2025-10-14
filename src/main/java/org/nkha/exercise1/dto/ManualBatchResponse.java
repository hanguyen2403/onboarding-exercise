package org.nkha.exercise1.dto;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.nkha.exercise1.event.ManualTopic.ManualBatchEvent;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class ManualBatchResponse {
    private List<ManualBatchEvent> batchOfEvents;

    private long numberOfMessagesLeft;

    private boolean hasMoreMessages;

    // Additional metadata
    private int batchSize;

    private String topicName;

    private long totalProcessed;
}
