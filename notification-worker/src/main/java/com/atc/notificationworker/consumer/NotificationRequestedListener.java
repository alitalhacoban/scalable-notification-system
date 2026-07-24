package com.atc.notificationworker.consumer;

import com.atc.common.event.NotificationRequestedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationRequestedListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationRequestedListener.class);

    @KafkaListener(topics = "notification-requests", groupId = "${spring.kafka.consumer.group-id}")
    public void onNotificationRequested(NotificationRequestedEvent event) {
        log.info("Would send notification [notificationId={}, campaignId={}, userId={}, title={}, body={}, requestedAt={}]",
                event.getNotificationId(),
                event.getCampaignId(),
                event.getUserId(),
                event.getTitle(),
                event.getBody(),
                event.getRequestedAt());
    }
}
