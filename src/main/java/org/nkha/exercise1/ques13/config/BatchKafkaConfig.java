package org.nkha.exercise1.ques13.config;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.nkha.exercise1.ques13.kafka.Ques13KafkaProps;
import org.nkha.exercise1.ques13.kafka.TopicNames;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration
@EnableConfigurationProperties(Ques13KafkaProps.class)
public class BatchKafkaConfig {

    private final Ques13KafkaProps kafkaProps;

    private final TopicNames topicNames;

    public BatchKafkaConfig(Ques13KafkaProps kafkaProps, TopicNames topicNames) {
        this.kafkaProps = kafkaProps;
        this.topicNames = topicNames;
    }

    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        return new KafkaAdmin(configs);
    }

    @Bean
    public NewTopic ques13Topic() {
        return new NewTopic("ques13.kafka", 3, (short) 1);
    }

    @Bean("ques13ConsumerFactory")
    public ConsumerFactory<String, String> ques13ConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, kafkaProps.getGroupId());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, kafkaProps.getMaxPollRecords());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, kafkaProps.getProperties().get("enable.auto.commit"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, kafkaProps.getProperties().get("key.deserializer"));
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, kafkaProps.getProperties().get("value.deserializer"));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean("ques13KafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> ques13KafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(ques13ConsumerFactory());
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean("ques13AdminClient")
    public AdminClient ques13AdminClient() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProps.getBootstrapServers());
        return AdminClient.create(configs);
    }
}