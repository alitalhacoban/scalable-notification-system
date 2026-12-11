package com.atc.notificationworker.outbox;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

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
