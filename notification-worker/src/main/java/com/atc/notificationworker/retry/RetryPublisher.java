package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.dlq.DeadLetterReason;
import com.atc.notificationworker.outbox.OutboxWriter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Routes notifications to the retry topic or the DLQ. Messages are written to the
 * transactional outbox (OutboxWriter) rather than sent to Kafka directly: a direct send
 * is asynchronous, so a broker failure after send() returned would silently lose the
 * message while its idempotency claim stays in place. Once these methods return, the
 * message is durable and OutboxRelay publishes it; a DB failure is thrown synchronously.
 */
@Service
public class RetryPublisher {

    private final OutboxWriter outboxWriter;
    private final String retryTopic;
    private final String dlqTopic;
    private final Duration initialBackoff;
    private final Duration maxBackoff;

    public RetryPublisher(
            OutboxWriter outboxWriter,
            @Value("${notification.worker.retry.topic}") String retryTopic,
            @Value("${notification.worker.dlq.topic}") String dlqTopic,
            @Value("${notification.worker.retry.initial-backoff}") Duration initialBackoff,
            @Value("${notification.worker.retry.max-backoff}") Duration maxBackoff) {
        this.outboxWriter = outboxWriter;
        this.retryTopic = retryTopic;
        this.dlqTopic = dlqTopic;
        this.initialBackoff = initialBackoff;
        this.maxBackoff = maxBackoff;
    }

    public void publishRetry(NotificationRequestedEvent notification, int retryCount, String lastError) {
        NotificationRetryEvent retryEvent = new NotificationRetryEvent(notification, retryCount, lastError);
        outboxWriter.enqueue(retryTopic, notification.getNotificationId(), retryEvent);
    }

    public void publishRetriesExhausted(NotificationRequestedEvent notification, int retryCount, String lastError) {
        publishToDlq(new NotificationRetryEvent(notification, retryCount, lastError, DeadLetterReason.RETRIES_EXHAUSTED));
    }

    /** Dead-letters a notification the provider rejected with a non-retryable error, skipping the retry topic. */
    public void publishPermanentFailure(NotificationRequestedEvent notification, int retryCount, String lastError) {
        publishToDlq(new NotificationRetryEvent(notification, retryCount, lastError, DeadLetterReason.PERMANENT));
    }

    private void publishToDlq(NotificationRetryEvent retryEvent) {
        outboxWriter.enqueue(dlqTopic, retryEvent.getNotification().getNotificationId(), retryEvent);
    }

    public Duration computeBackoff(int retryCount) {
        long millis = initialBackoff.toMillis() * (1L << Math.max(0, retryCount - 1));
        return Duration.ofMillis(Math.min(millis, maxBackoff.toMillis()));
    }
}
