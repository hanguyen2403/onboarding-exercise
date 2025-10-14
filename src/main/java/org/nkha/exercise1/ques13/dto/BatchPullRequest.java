package org.nkha.exercise1.ques13.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.Data;

@Data
public class BatchPullRequest {
    @Min(value = 1, message = "Maximum events must be at least 1")
    @Max(value = 1000, message = "Maximum events cannot exceed 1000")
    private int maxEvents = 10;

    private long timeoutMs = 5000;
}