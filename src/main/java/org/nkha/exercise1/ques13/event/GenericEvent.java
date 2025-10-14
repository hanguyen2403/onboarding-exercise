package org.nkha.exercise1.ques13.event;


import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Model cho Generic Event - Đại diện cho một message từ Kafka - Chứa metadata: partition, offset, timestamp
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class GenericEvent {

    private String id;

    private Instant timestamp;

    private String eventType;

    private Object payload;

    private int partition;

    private long offset;
}
