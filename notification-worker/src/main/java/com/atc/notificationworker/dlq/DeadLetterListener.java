package com.atc.notificationworker.dlq;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.retry.NotificationRetryEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Consumes notification-dlq purely to make dead-lettered notifications visible and
 * reprocessable via DeadLetterController, instead of requiring manual inspection in
 * Kafka UI. Reuses retryListenerContainerFactory since the DLQ payload is the same
 * NotificationRetryEvent type as the retry topic - only the groupId differs.
 */
@Component
public class DeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterListener.class);

    private final DeadLetterNotificationRepository repository;

    public DeadLetterListener(DeadLetterNotificationRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(
            topics = "${notification.worker.dlq.topic}",
            groupId = "${notification.worker.dlq.consumer.group-id}",
            containerFactory = "retryListenerContainerFactory")
    public void onDeadLettered(NotificationRetryEvent event) {
        NotificationRequestedEvent notification = event.getNotification();
        DeadLetterReason failureType = event.getFailureType() != null
                ? event.getFailureType()
                : DeadLetterReason.RETRIES_EXHAUSTED;
        log.warn("Persisting dead-lettered notification [notificationId={}, campaignId={}, retryCount={}, failureType={}]",
                notification.getNotificationId(), notification.getCampaignId(), event.getRetryCount(), failureType);

        repository.save(new DeadLetterNotification(
                notification.getNotificationId(),
                notification.getCampaignId(),
                notification.getUserId(),
                notification.getTitle(),
                notification.getBody(),
                notification.getRequestedAt(),
                event.getRetryCount(),
                event.getLastError(),
                Instant.now(),
                failureType));
    }
}
