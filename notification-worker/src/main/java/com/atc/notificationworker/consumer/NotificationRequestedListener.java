package com.atc.notificationworker.consumer;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.idempotency.IdempotencyService;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.retry.RetryPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class NotificationRequestedListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationRequestedListener.class);

    private final IdempotencyService idempotencyService;
    private final MockProviderClient providerClient;
    private final RetryPublisher retryPublisher;

    public NotificationRequestedListener(
            IdempotencyService idempotencyService,
            MockProviderClient providerClient,
            RetryPublisher retryPublisher) {
        this.idempotencyService = idempotencyService;
        this.providerClient = providerClient;
        this.retryPublisher = retryPublisher;
    }

    @KafkaListener(
            topics = "notification-requests",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "batchListenerContainerFactory")
    public void onNotificationRequested(List<NotificationRequestedEvent> events) {
        List<NotificationRequestedEvent> toSend = events.stream()
                .filter(event -> {
                    boolean claimed = idempotencyService.tryMarkProcessed(event.getNotificationId());
                    if (!claimed) {
                        log.info("Skipping duplicate notification [notificationId={}, campaignId={}, userId={}] - already processed",
                                event.getNotificationId(),
                                event.getCampaignId(),
                                event.getUserId());
                    }
                    return claimed;
                })
                .toList();

        if (toSend.isEmpty()) {
            return;
        }

        try {
            providerClient.sendBatch(toSend);
            log.info("Sent notification batch [size={}]", toSend.size());
        } catch (Exception e) {
            log.error("Failed to send notification batch [size={}] - queueing for retry", toSend.size(), e);
            for (NotificationRequestedEvent event : toSend) {
                retryPublisher.publishRetry(event, 1, e.getMessage());
            }
        }
    }
}
