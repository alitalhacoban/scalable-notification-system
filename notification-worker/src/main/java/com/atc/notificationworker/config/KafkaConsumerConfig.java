package com.atc.notificationworker.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonDeserializer;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public DefaultKafkaConsumerFactoryCustomizer jsonDeserializerCustomizer() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        return factory -> factory.setValueDeserializer(new JsonDeserializer<>(objectMapper));
    }
}
