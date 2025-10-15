package org.nkha.exercise1.ques13.kafka;


import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TopicNames {

    @Value("${ques13.topic}")
    private String ques13Topic;

    public String getQues13Topic() {
        return ques13Topic;
    }
}

