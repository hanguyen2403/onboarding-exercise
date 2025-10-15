package org.nkha.exercise1.ques13.controller;

import org.nkha.exercise1.ques13.event.TestProducer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Controller để tạo test data
 */
@RestController
@RequestMapping("/ques13/test")
public class TestController {

    private final TestProducer testProducer;

    public TestController(TestProducer testProducer) {
        this.testProducer = testProducer;
    }

    /**
     * Tạo test messages
     */
    @PostMapping("/produce/{count}")
    public String produceMessages(@PathVariable int count) {
        try {
            testProducer.produceTestMessages(count);
            return String.format("✅ Successfully produced %d messages", count);
        } catch (Exception e) {
            return String.format("❌ Error producing messages: %s", e.getMessage());
        }
    }

    /**
     * Health check
     */
    @GetMapping("/health")
    public String health() {
        return "🟢 Test endpoints are working!";
    }
}

