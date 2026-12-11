package com.atc.notificationapi.campaign;

import com.atc.common.event.NotificationRequestedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class NotificationRequestPublisher {

    private static final Logger log = LoggerFactory.getLogger(NotificationRequestPublisher.class);

    private final KafkaTemplate<String, NotificationRequestedEvent> kafkaTemplate;
    private final String topic;
    private final int maxUserIds;
    private final Duration publishTimeout;

    public NotificationRequestPublisher(
            KafkaTemplate<String, NotificationRequestedEvent> kafkaTemplate,
            @Value("${notification.kafka.notification-requests.topic}") String topic,
            @Value("${notification.campaign.max-user-ids}") int maxUserIds,
            @Value("${notification.campaign.publish-timeout}") Duration publishTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.maxUserIds = maxUserIds;
        this.publishTimeout = publishTimeout;
    }

    /**
     * Publishes one event per user and waits (bounded by {@code publishTimeout}) for the broker acks,
     * so the response reports what actually reached Kafka. Notification IDs are derived from
     * campaignId + userId, so a client retrying a partially failed request re-sends the same IDs and
     * the worker's idempotency check drops the ones that already went through.
     */
    public CampaignResponse publish(CampaignRequest request) {
        List<String> userIds = request.getUserIds();
        if (userIds == null || userIds.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userIds must not be empty");
        }
        if (userIds.size() > maxUserIds) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "userIds must not exceed " + maxUserIds + " (got " + userIds.size() + ")");
        }
        if (!StringUtils.hasText(request.getTitle())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "title must not be blank");
        }
        if (!StringUtils.hasText(request.getBody())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "body must not be blank");
        }

        String campaignId = StringUtils.hasText(request.getCampaignId())
                ? request.getCampaignId()
                : UUID.randomUUID().toString();
        Instant requestedAt = Instant.now();
        long deadlineNanos = System.nanoTime() + publishTimeout.toNanos();

        List<CompletableFuture<SendResult<String, NotificationRequestedEvent>>> futures = new ArrayList<>(userIds.size());
        int failed = 0;
        Throwable firstError = null;

        for (String userId : userIds) {
            if (System.nanoTime() - deadlineNanos >= 0) {
                // Out of time (typically send() kept blocking on metadata because the broker is down):
                // don't start more sends, report the rest as failed so the client retries them.
                failed++;
                continue;
            }

            NotificationRequestedEvent event = new NotificationRequestedEvent();
            event.setNotificationId(notificationId(campaignId, userId));
            event.setCampaignId(campaignId);
            event.setUserId(userId);
            event.setTitle(request.getTitle());
            event.setBody(request.getBody());
            event.setRequestedAt(requestedAt);

            try {
                futures.add(kafkaTemplate.send(topic, event.getNotificationId(), event));
            } catch (RuntimeException e) {
                // Synchronous failure: serialization error, or max.block.ms exceeded waiting for metadata/buffer.
                failed++;
                if (firstError == null) {
                    firstError = e;
                }
            }
        }

        awaitAll(futures, deadlineNanos);

        int published = 0;
        for (CompletableFuture<SendResult<String, NotificationRequestedEvent>> future : futures) {
            if (future.isDone() && !future.isCompletedExceptionally()) {
                published++;
            } else {
                // Failed, or not acked within the timeout. An unacked send may still land later;
                // that's fine because a retry re-sends the same deterministic notification ID.
                failed++;
                if (firstError == null && future.isCompletedExceptionally()) {
                    firstError = future.exceptionNow();
                }
            }
        }

        if (failed > 0) {
            log.warn("Campaign publish incomplete [campaignId={}, requested={}, published={}, failed={}]",
                    campaignId, userIds.size(), published, failed, firstError);
        }

        return new CampaignResponse(campaignId, userIds.size(), published, failed, requestedAt);
    }

    static String notificationId(String campaignId, String userId) {
        // \u0000 separator keeps ("a","bc") and ("ab","c") from colliding.
        byte[] name = (campaignId + "\u0000" + userId).getBytes(StandardCharsets.UTF_8);
        return UUID.nameUUIDFromBytes(name).toString();
    }

    private static void awaitAll(List<? extends CompletableFuture<?>> futures, long deadlineNanos) {
        if (futures.isEmpty()) {
            return;
        }
        long remaining = Math.max(0, deadlineNanos - System.nanoTime());
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .handle((result, ex) -> null) // individual outcomes are inspected by the caller
                    .get(remaining, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            // Caller counts the still-pending futures as failed.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // Not reachable: handle() swallows the exception.
        }
    }
}
