package com.atc.notificationworker.consumer;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.idempotency.IdempotencyService;
import com.atc.notificationworker.provider.FailureType;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.provider.ProviderErrorClassifier;
import com.atc.notificationworker.provider.SendNotificationResponse;
import com.atc.notificationworker.retry.RetryPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class NotificationRequestedListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationRequestedListener.class);

    private final IdempotencyService idempotencyService;
    private final MockProviderClient providerClient;
    private final RetryPublisher retryPublisher;
    private final ProviderErrorClassifier errorClassifier;

    public NotificationRequestedListener(
            IdempotencyService idempotencyService,
            MockProviderClient providerClient,
            RetryPublisher retryPublisher,
            ProviderErrorClassifier errorClassifier) {
        this.idempotencyService = idempotencyService;
        this.providerClient = providerClient;
        this.retryPublisher = retryPublisher;
        this.errorClassifier = errorClassifier;
    }

    @KafkaListener(
            topics = "${notification.kafka.notification-requests.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "batchListenerContainerFactory")
    public void onNotificationRequested(List<NotificationRequestedEvent> events) {
        List<NotificationRequestedEvent> unqueued = new ArrayList<>();
        sendClaimed(events, unqueued);

        if (!unqueued.isEmpty()) {
            unqueued.forEach(event -> idempotencyService.releaseClaim(event.getNotificationId()));
            throw new RetryQueueUnavailableException(unqueued.size());
        }
    }

    private void sendClaimed(List<NotificationRequestedEvent> events, List<NotificationRequestedEvent> unqueued) {
        List<NotificationRequestedEvent> toSend = new ArrayList<>();
        for (NotificationRequestedEvent event : events) {
            switch (idempotencyService.tryClaim(event.getNotificationId())) {
                case CLAIMED -> toSend.add(event);
                case DUPLICATE -> log.info("Skipping duplicate notification [notificationId={}, campaignId={}, userId={}] - already processed",
                        event.getNotificationId(),
                        event.getCampaignId(),
                        event.getUserId());
                case UNAVAILABLE -> {
                    log.warn("Idempotency claim failed, queueing for retry [notificationId={}]", event.getNotificationId());
                    queueRetry(event, "idempotency claim failed", unqueued);
                }
            }
        }

        if (toSend.isEmpty()) {
            return;
        }

        try {
            List<SendNotificationResponse> results = providerClient.sendBatch(toSend);
            Map<String, NotificationRequestedEvent> byNotificationId = toSend.stream()
                    .collect(Collectors.toMap(NotificationRequestedEvent::getNotificationId, Function.identity()));

            List<SendNotificationResponse> failed = results.stream()
                    .filter(result -> !"SENT".equals(result.getStatus()))
                    .toList();

            for (SendNotificationResponse result : failed) {
                NotificationRequestedEvent event = byNotificationId.get(result.getNotificationId());
                if (errorClassifier.classify(result) == FailureType.PERMANENT) {
                    log.warn("Notification permanently rejected within batch, routing to DLQ without retry [notificationId={}, errorCode={}, error={}]",
                            result.getNotificationId(), result.getErrorCode(), result.getError());
                    queueDeadLetter(event, result.getError(), unqueued);
                } else {
                    log.warn("Notification failed within batch, queueing for retry [notificationId={}, errorCode={}, error={}]",
                            result.getNotificationId(), result.getErrorCode(), result.getError());
                    queueRetry(event, result.getError(), unqueued);
                }
            }

            log.info("Sent notification batch [size={}, failedCount={}]", toSend.size(), failed.size());
        } catch (Exception e) {
            // Always retried, even on a 4xx: a whole-batch rejection may be caused by a single
            // bad item, and the retry path re-sends each notification individually via /send,
            // where a permanent error is then classified per notification. Dead-lettering the
            // whole batch here would also dead-letter its healthy notifications.
            log.error("Failed to send notification batch [size={}] - queueing for retry", toSend.size(), e);
            for (NotificationRequestedEvent event : toSend) {
                queueRetry(event, e.getMessage(), unqueued);
            }
        }
    }

    private void queueRetry(NotificationRequestedEvent event, String lastError, List<NotificationRequestedEvent> unqueued) {
        enqueue(event, () -> retryPublisher.publishRetry(event, 1, lastError), unqueued);
    }

    private void queueDeadLetter(NotificationRequestedEvent event, String lastError, List<NotificationRequestedEvent> unqueued) {
        enqueue(event, () -> retryPublisher.publishPermanentFailure(event, 0, lastError), unqueued);
    }

    /**
     * A failed outbox write (DB unavailable) leaves the event queued nowhere; collect it so
     * its claim is released and the batch is redelivered instead of the event being lost.
     * Once the outbox write succeeds the message is durable, so Kafka publish failures can
     * no longer reach this path - OutboxRelay retries them.
     */
    private void enqueue(NotificationRequestedEvent event, Runnable publish, List<NotificationRequestedEvent> unqueued) {
        try {
            publish.run();
        } catch (RuntimeException e) {
            log.warn("Could not write notification to retry/DLQ outbox [notificationId={}]", event.getNotificationId(), e);
            unqueued.add(event);
        }
    }
}
