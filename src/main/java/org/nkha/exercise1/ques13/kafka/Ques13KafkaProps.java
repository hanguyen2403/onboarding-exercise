package org.nkha.exercise1.ques13.kafka;

import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ques13.kafka")
@Getter
@AllArgsConstructor
public class Ques13KafkaProps {

    private final String bootstrapServers;

    private final String groupId;

    private final int maxPollRecords;

    private final Map<String, String> properties;
}

