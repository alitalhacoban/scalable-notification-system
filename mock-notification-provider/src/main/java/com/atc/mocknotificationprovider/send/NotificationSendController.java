package com.atc.mocknotificationprovider.send;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/notifications")
public class NotificationSendController {

    private static final Logger log = LoggerFactory.getLogger(NotificationSendController.class);

    private final ProviderRateLimiter rateLimiter;

    public NotificationSendController(ProviderRateLimiter rateLimiter) {
        this.rateLimiter = rateLimiter;
    }

    @PostMapping("/send")
    public SendNotificationResponse send(@RequestBody SendNotificationRequest request) {
        if (!rateLimiter.tryAcquire()) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "rate limit exceeded");
        }
        if (!StringUtils.hasText(request.getNotificationId())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "notificationId must not be blank");
        }
        if (!StringUtils.hasText(request.getUserId())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userId must not be blank");
        }

        log.info("Sending notification [notificationId={}, campaignId={}, userId={}, title={}]",
                request.getNotificationId(),
                request.getCampaignId(),
                request.getUserId(),
                request.getTitle());

        return new SendNotificationResponse(
                request.getNotificationId(),
                "SENT",
                UUID.randomUUID().toString(),
                Instant.now());
    }
}
