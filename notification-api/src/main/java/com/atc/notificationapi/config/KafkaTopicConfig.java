package com.atc.notificationapi.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic notificationRequestsTopic(
            @Value("${notification.kafka.notification-requests.topic}") String topicName,
            @Value("${notification.kafka.notification-requests.partitions}") int partitions,
            @Value("${notification.kafka.replication-factor}") int replicationFactor) {
        return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(replicationFactor)
                .build();
    }
}
