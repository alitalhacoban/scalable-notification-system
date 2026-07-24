package com.atc.notificationworker.consumer;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.idempotency.IdempotencyService;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.provider.SendNotificationResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationRequestedListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationRequestedListener.class);

    private final IdempotencyService idempotencyService;
    private final MockProviderClient providerClient;

    public NotificationRequestedListener(IdempotencyService idempotencyService, MockProviderClient providerClient) {
        this.idempotencyService = idempotencyService;
        this.providerClient = providerClient;
    }

    @KafkaListener(topics = "notification-requests", groupId = "${spring.kafka.consumer.group-id}")
    public void onNotificationRequested(NotificationRequestedEvent event) {
        if (!idempotencyService.tryMarkProcessed(event.getNotificationId())) {
            log.info("Skipping duplicate notification [notificationId={}, campaignId={}, userId={}] - already processed",
                    event.getNotificationId(),
                    event.getCampaignId(),
                    event.getUserId());
            return;
        }

        try {
            SendNotificationResponse response = providerClient.send(event);
            log.info("Sent notification [notificationId={}, campaignId={}, userId={}, status={}, providerMessageId={}]",
                    event.getNotificationId(),
                    event.getCampaignId(),
                    event.getUserId(),
                    response.getStatus(),
                    response.getProviderMessageId());
        } catch (Exception e) {
            log.error("Failed to send notification [notificationId={}, campaignId={}, userId={}]",
                    event.getNotificationId(),
                    event.getCampaignId(),
                    event.getUserId(),
                    e);
        }
    }
}
