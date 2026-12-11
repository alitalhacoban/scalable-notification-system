package com.atc.notificationworker.outbox;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * (De)serializes outbox payloads with the same settings as the Kafka producer's
 * serializer (KafkaProducerConfig), so a relayed message is byte-for-byte what a direct
 * publish would have produced. Deliberately not a Spring JsonMapper bean: exposing one
 * would make Spring Boot's own Jackson autoconfiguration back off.
 */
final class OutboxPayloadCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    private OutboxPayloadCodec() {
    }

    static String encode(NotificationRetryEvent event) {
        return MAPPER.writeValueAsString(event);
    }

    static NotificationRetryEvent decode(String payload) {
        return MAPPER.readValue(payload, NotificationRetryEvent.class);
    }
}
