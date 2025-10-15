package org.nkha.exercise1.ques13.controller;

import jakarta.validation.Valid;
import org.nkha.exercise1.ques13.dto.BatchPullRequest;
import org.nkha.exercise1.ques13.dto.BatchPullResponse;
import org.nkha.exercise1.ques13.service.BatchConsumerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;


/**
 * REST Controller để expose APIs cho batch consumption - POST /api/v1/batch/consume: consume với request body - GET /api/v1/batch/consume: consume với query
 * parameters - Trả về BatchPullResponse với 3 fields theo yêu cầu
 */
@RestController
@RequestMapping("/ques13/batch")
public class BatchConsumeController {

    private final BatchConsumerService batchConsumerService;

    public BatchConsumeController(BatchConsumerService batchConsumerService) {
        this.batchConsumerService = batchConsumerService;
    }

    /**
     * POST endpoint để consume batch messages
     * <p>
     * Request body: BatchPullRequest - maxEvents: số events tối đa muốn lấy (default: 10) - timeoutMs: timeout cho việc poll (default: 5000ms)
     * <p>
     * Response: BatchPullResponse - batchOfEvents: danh sách events đã lấy - numberOfMessagesLeft: số messages còn lại - hasMessagesLeft: boolean có messages
     * còn lại
     */
    @PostMapping("/consume")
    public ResponseEntity<BatchPullResponse> consumeBatch(@Valid @RequestBody BatchPullRequest request) {
        try {
            System.out.printf("Consuming batch: maxEvents=%d, timeout=%d%n",
                    request.getMaxEvents(), request.getTimeoutMs());

            BatchPullResponse response = batchConsumerService.pullBatch(
                    request.getMaxEvents(),
                    request.getTimeoutMs()
            );

            System.out.printf("Batch consumed: %d events, %d remaining%n",
                    response.getBatchOfEvents().size(),
                    response.getNumberOfMessagesLeft());

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            System.err.printf("Error consuming batch: %s%n", e.getMessage());
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * GET endpoint để consume batch messages với query parameters
     * <p>
     * Query parameters: - maxEvents: số events tối đa (default: 10) - timeoutMs: timeout milliseconds (default: 5000)
     * <p>
     * Dễ dàng test bằng browser hoặc curl
     */
    @GetMapping("/consume")
    public ResponseEntity<BatchPullResponse> consumeBatchWithDefaults(
            @RequestParam(defaultValue = "10") int maxEvents,
            @RequestParam(defaultValue = "5000") long timeoutMs) {

        try {
            System.out.printf("Consuming batch (GET): maxEvents=%d, timeout=%d%n",
                    maxEvents, timeoutMs);

            BatchPullResponse response = batchConsumerService.pullBatch(maxEvents, timeoutMs);

            System.out.printf("Batch consumed (GET): %d events, %d remaining%n",
                    response.getBatchOfEvents().size(),
                    response.getNumberOfMessagesLeft());

            return ResponseEntity.ok(response);
        } catch (Exception e) {
            System.err.printf("Error consuming batch (GET): %s%n", e.getMessage());
            return ResponseEntity.internalServerError().build();
        }
    }
}

