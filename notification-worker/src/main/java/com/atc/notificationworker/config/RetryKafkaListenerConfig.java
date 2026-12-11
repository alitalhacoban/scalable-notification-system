package com.atc.notificationworker.config;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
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
 *
 * <p>The error handler uses the same exponential backoff as the batch listener. Listeners on
 * this factory write to the DB synchronously (the outbox, the DLQ table); if that write
 * fails, the record must be redelivered with backoff rather than skipped after Spring's
 * default 10 quick attempts, which would lose it.
 */
@Configuration
public class RetryKafkaListenerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationRetryEvent> retryListenerContainerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${notification.worker.retry.consumer.group-id}") String groupId,
            @Value("${notification.worker.batch-error.initial-interval}") Duration initialInterval,
            @Value("${notification.worker.batch-error.max-interval}") Duration maxInterval,
            @Value("${notification.worker.batch-error.max-elapsed-time}") Duration maxElapsedTime) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        JsonMapper jsonMapper = JsonMapper.builder().build();
        JacksonJsonDeserializer<NotificationRetryEvent> valueDeserializer =
                new JacksonJsonDeserializer<>(NotificationRetryEvent.class, jsonMapper);
        valueDeserializer.trustedPackages("com.atc.*");

        ConsumerFactory<String, NotificationRetryEvent> consumerFactory =
                new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), valueDeserializer);

        ConcurrentKafkaListenerContainerFactory<String, NotificationRetryEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);

        ExponentialBackOff backOff = new ExponentialBackOff(initialInterval.toMillis(), 2.0);
        backOff.setMaxInterval(maxInterval.toMillis());
        backOff.setMaxElapsedTime(maxElapsedTime.toMillis());
        factory.setCommonErrorHandler(new DefaultErrorHandler(backOff));
        return factory;
    }
}
