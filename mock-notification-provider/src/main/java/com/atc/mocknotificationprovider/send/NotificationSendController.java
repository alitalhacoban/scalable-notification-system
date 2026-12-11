package com.atc.mocknotificationprovider.send;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/notifications")
public class NotificationSendController {

    private static final Logger log = LoggerFactory.getLogger(NotificationSendController.class);

    private final ProviderRateLimiter rateLimiter;
    private final DeliveryEventPublisher deliveryEventPublisher;
    private final String simulatedFailureUserId;

    public NotificationSendController(
            ProviderRateLimiter rateLimiter,
            DeliveryEventPublisher deliveryEventPublisher,
            @Value("${mock.provider.simulated-failure.user-id}") String simulatedFailureUserId) {
        this.rateLimiter = rateLimiter;
        this.deliveryEventPublisher = deliveryEventPublisher;
        this.simulatedFailureUserId = simulatedFailureUserId;
    }

    @PostMapping("/send")
    public SendNotificationResponse send(@RequestBody SendNotificationRequest request) {
        if (!rateLimiter.tryAcquire()) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "rate limit exceeded");
        }
        return sendOne(request);
    }

    @PostMapping("/send-batch")
    public SendBatchResponse sendBatch(@RequestBody SendBatchRequest request) {
        if (!rateLimiter.tryAcquire()) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "rate limit exceeded");
        }
        List<SendNotificationResponse> results = request.getNotifications().stream()
                .map(this::sendOneForBatch)
                .toList();
        return new SendBatchResponse(results);
    }

    /**
     * Unlike sendOne (used by the single-send endpoint, where a thrown exception is the
     * expected failure signal), a batch failure must not abort sibling items - each
     * notification in the batch is independent, so a per-item failure is reported as a
     * FAILED result entry rather than propagated as an exception.
     */
    private SendNotificationResponse sendOneForBatch(SendNotificationRequest request) {
        try {
            return sendOne(request);
        } catch (ResponseStatusException e) {
            return new SendNotificationResponse(
                    request.getNotificationId(), "FAILED", null, null, e.getReason(), e.getStatusCode().value());
        }
    }

    private SendNotificationResponse sendOne(SendNotificationRequest request) {
        if (!StringUtils.hasText(request.getNotificationId())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "notificationId must not be blank");
        }
        if (!StringUtils.hasText(request.getUserId())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userId must not be blank");
        }
        if (simulatedFailureUserId.equals(request.getUserId())) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "invalid device token");
        }

        log.info("Sending notification [notificationId={}, campaignId={}, userId={}, title={}]",
                request.getNotificationId(),
                request.getCampaignId(),
                request.getUserId(),
                request.getTitle());

        deliveryEventPublisher.publish(request.getNotificationId(), request.getCampaignId(), request.getUserId());

        return new SendNotificationResponse(
                request.getNotificationId(),
                "SENT",
                UUID.randomUUID().toString(),
                Instant.now(),
                null,
                null);
    }
}
