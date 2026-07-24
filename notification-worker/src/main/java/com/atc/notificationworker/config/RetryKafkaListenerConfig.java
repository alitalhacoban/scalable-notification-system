package com.atc.notificationworker.config;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * The primary listener's shared consumer factory has its default JSON deserialization
 * type pinned to NotificationRequestedEvent via properties, so the retry consumer group
 * (which deserializes NotificationRetryEvent instead) needs its own independent factory
 * rather than reusing that shared one. The consumer factory is built inline (not
 * exposed as its own @Bean) because Spring Boot's autoconfigured default ConsumerFactory
 * backs off as soon as any ConsumerFactory bean is present, regardless of its generic
 * type parameters.
 */
@Configuration
public class RetryKafkaListenerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationRetryEvent> retryListenerContainerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${notification.worker.retry.consumer.group-id}") String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        JsonDeserializer<NotificationRetryEvent> valueDeserializer =
                new JsonDeserializer<>(NotificationRetryEvent.class, objectMapper);
        valueDeserializer.trustedPackages("com.atc.*");

        ConsumerFactory<String, NotificationRetryEvent> consumerFactory =
                new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), valueDeserializer);

        ConcurrentKafkaListenerContainerFactory<String, NotificationRetryEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }
}
