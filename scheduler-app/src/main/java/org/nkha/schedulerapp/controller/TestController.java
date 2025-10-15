package org.nkha.schedulerapp.controller;

import java.util.HashMap;
import java.util.Map;
import org.nkha.schedulerapp.services.ApiCallService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/test")
public class TestController {

    private final ApiCallService apiCallService;

    public TestController(ApiCallService apiCallService) {
        this.apiCallService = apiCallService;
    }

    // Manual trigger batch consume
    @PostMapping("/trigger")
    public String manualTrigger() {
        return apiCallService.manualCall();
    }

    @PostMapping("/produce/{count}")
    public String produceTestMessages(@PathVariable int count) {
        return apiCallService.produceTestMessages(count);
    }

    @GetMapping("/stats")
    public Map<String, Object> getStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalScheduledCalls", apiCallService.getTotalCalls());
        stats.put("intervalMinutes", 5);

        stats.put("config", Map.of(
                "baseUrl", apiCallService.getBaseUrl(),
                "batchEndpoint", apiCallService.getBatchEndpoint(),
                "testEndpoint", apiCallService.getTestEndpoint()
        ));

        return stats;
    }

    @GetMapping("/endpoints")
    public Map<String, String> getEndpoints() {
        Map<String, String> endpoints = new HashMap<>();
        endpoints.put("batchConsume", apiCallService.getBaseUrl() + apiCallService.getBatchEndpoint());
        endpoints.put("testProduce", apiCallService.getBaseUrl() + apiCallService.getTestEndpoint() + "{count}");
        return endpoints;
    }
}