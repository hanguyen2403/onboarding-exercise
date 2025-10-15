package org.nkha.schedulerapp.services;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

@Service
@Getter
public class ApiCallService {
    private final RestTemplate restTemplate;

    @Value("${ques13.service.base-url}")
    private String baseUrl;

    @Value("${ques13.service.batch-endpoint}")
    private String batchEndpoint;

    @Value("${ques13.service.test-endpoint}")
    private String testEndpoint;

    @Value("${scheduler.batch.max-events}")
    private int maxEvents;

    private long totalCalls = 0;

    public ApiCallService(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    @Scheduled(fixedRate = 300000, initialDelay = 60000)
    public void callBatchConsumerApi() {
        totalCalls++;
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

        System.out.printf("\n🕐 [%s] Scheduled API call #%d%n", timestamp, totalCalls);

        try {
            String url = String.format("%s%s?maxEvents=%d", baseUrl, batchEndpoint, maxEvents);

            System.out.printf("🌐 Calling: GET %s%n", url);

            String response = restTemplate.getForObject(url, String.class);

            System.out.printf("✅ Response received: %s%n",
                    response != null ? response.substring(0, Math.min(100, response.length())) + "..." : "null");

        } catch (RestClientException e) {
            System.err.printf("❌ API call failed: %s%n", e.getMessage());
        }

        System.out.printf("✅ Scheduled call #%d completed%n\n", totalCalls);
    }

    public String manualCall() {
        System.out.printf("🔧 Manual batch consume call triggered%n");

        try {
            String url = String.format("%s%s?maxEvents=%d", baseUrl, batchEndpoint, maxEvents);
            System.out.printf("🌐 Manual call: GET %s%n", url);
            return restTemplate.getForObject(url, String.class);
        } catch (RestClientException e) {
            System.err.printf("❌ Manual call failed: %s%n", e.getMessage());
            throw e;
        }
    }
    public String produceTestMessages(int count) {
        System.out.printf("🔧 Produce test messages: count=%d%n", count);

        try {
            // ✅ SỬA: Sử dụng test endpoint từ config
            String url = String.format("%s%s%d", baseUrl, testEndpoint, count);
            System.out.printf("🌐 Produce call: POST %s%n", url);

            return restTemplate.postForObject(url, null, String.class);
        } catch (RestClientException e) {
            System.err.printf("❌ Produce call failed: %s%n", e.getMessage());
            throw e;
        }
    }
}
