package org.nkha.exercise1.ques13.dto;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.nkha.exercise1.ques13.event.GenericEvent;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class BatchPullResponse {
    private List<GenericEvent> batchOfEvents;

    private long numberOfMessagesLeft;

    private boolean hasMessagesLeft;
}
