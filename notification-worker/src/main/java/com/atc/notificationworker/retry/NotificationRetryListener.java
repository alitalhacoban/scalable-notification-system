package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.provider.FailureType;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.provider.ProviderErrorClassifier;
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
    private final ProviderErrorClassifier errorClassifier;
    private final int maxRetries;

    public NotificationRetryListener(
            MockProviderClient providerClient,
            RetryPublisher retryPublisher,
            ProviderErrorClassifier errorClassifier,
            @Value("${notification.worker.retry.max-retries}") int maxRetries) {
        this.providerClient = providerClient;
        this.retryPublisher = retryPublisher;
        this.errorClassifier = errorClassifier;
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
            if (errorClassifier.classify(e) == FailureType.PERMANENT) {
                log.error("Retry hit a permanent error, routing to DLQ without further retries [notificationId={}, retryCount={}]",
                        notification.getNotificationId(), retryEvent.getRetryCount(), e);
                retryPublisher.publishPermanentFailure(notification, retryEvent.getRetryCount(), e.getMessage());
                return;
            }
            int nextRetryCount = retryEvent.getRetryCount() + 1;
            if (nextRetryCount > maxRetries) {
                log.error("Retry attempts exhausted, routing to DLQ [notificationId={}, retryCount={}]",
                        notification.getNotificationId(), retryEvent.getRetryCount(), e);
                retryPublisher.publishRetriesExhausted(notification, retryEvent.getRetryCount(), e.getMessage());
            } else {
                log.warn("Retry failed, requeueing [notificationId={}, nextRetryCount={}]",
                        notification.getNotificationId(), nextRetryCount, e);
                retryPublisher.publishRetry(notification, nextRetryCount, e.getMessage());
            }
        }
    }
}
