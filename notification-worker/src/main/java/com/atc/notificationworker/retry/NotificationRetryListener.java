package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.provider.MockProviderClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class NotificationRetryListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationRetryListener.class);

    private final MockProviderClient providerClient;
    private final RetryPublisher retryPublisher;
    private final int maxRetries;

    public NotificationRetryListener(
            MockProviderClient providerClient,
            RetryPublisher retryPublisher,
            @Value("${notification.worker.retry.max-retries}") int maxRetries) {
        this.providerClient = providerClient;
        this.retryPublisher = retryPublisher;
        this.maxRetries = maxRetries;
    }

    @KafkaListener(
            topics = "${notification.worker.retry.topic}",
            groupId = "${notification.worker.retry.consumer.group-id}",
            containerFactory = "retryListenerContainerFactory")
    public void onRetry(NotificationRetryEvent retryEvent) throws InterruptedException {
        NotificationRequestedEvent notification = retryEvent.getNotification();

        Duration backoff = retryPublisher.computeBackoff(retryEvent.getRetryCount());
        log.info("Retrying notification [notificationId={}, retryCount={}] after backoff={}",
                notification.getNotificationId(), retryEvent.getRetryCount(), backoff);
        Thread.sleep(backoff.toMillis());

        try {
            providerClient.send(notification);
            log.info("Retry succeeded [notificationId={}, retryCount={}]",
                    notification.getNotificationId(), retryEvent.getRetryCount());
        } catch (Exception e) {
            int nextRetryCount = retryEvent.getRetryCount() + 1;
            if (nextRetryCount > maxRetries) {
                log.error("Retry attempts exhausted, routing to DLQ [notificationId={}, retryCount={}]",
                        notification.getNotificationId(), retryEvent.getRetryCount(), e);
                retryPublisher.publishToDlq(new NotificationRetryEvent(notification, retryEvent.getRetryCount(), e.getMessage()));
            } else {
                log.warn("Retry failed, requeueing [notificationId={}, nextRetryCount={}]",
                        notification.getNotificationId(), nextRetryCount, e);
                retryPublisher.publishRetry(notification, nextRetryCount, e.getMessage());
            }
        }
    }
}
