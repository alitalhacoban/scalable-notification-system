package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.dlq.DeadLetterReason;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class RetryPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String retryTopic;
    private final String dlqTopic;
    private final Duration initialBackoff;
    private final Duration maxBackoff;

    public RetryPublisher(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${notification.worker.retry.topic}") String retryTopic,
            @Value("${notification.worker.dlq.topic}") String dlqTopic,
            @Value("${notification.worker.retry.initial-backoff}") Duration initialBackoff,
            @Value("${notification.worker.retry.max-backoff}") Duration maxBackoff) {
        this.kafkaTemplate = kafkaTemplate;
        this.retryTopic = retryTopic;
        this.dlqTopic = dlqTopic;
        this.initialBackoff = initialBackoff;
        this.maxBackoff = maxBackoff;
    }

    public void publishRetry(NotificationRequestedEvent notification, int retryCount, String lastError) {
        NotificationRetryEvent retryEvent = new NotificationRetryEvent(notification, retryCount, lastError);
        kafkaTemplate.send(retryTopic, notification.getNotificationId(), retryEvent);
    }

    public void publishRetriesExhausted(NotificationRequestedEvent notification, int retryCount, String lastError) {
        publishToDlq(new NotificationRetryEvent(notification, retryCount, lastError, DeadLetterReason.RETRIES_EXHAUSTED));
    }

    /** Dead-letters a notification the provider rejected with a non-retryable error, skipping the retry topic. */
    public void publishPermanentFailure(NotificationRequestedEvent notification, int retryCount, String lastError) {
        publishToDlq(new NotificationRetryEvent(notification, retryCount, lastError, DeadLetterReason.PERMANENT));
    }

    private void publishToDlq(NotificationRetryEvent retryEvent) {
        kafkaTemplate.send(dlqTopic, retryEvent.getNotification().getNotificationId(), retryEvent);
    }

    public Duration computeBackoff(int retryCount) {
        long millis = initialBackoff.toMillis() * (1L << Math.max(0, retryCount - 1));
        return Duration.ofMillis(Math.min(millis, maxBackoff.toMillis()));
    }
}
