package com.atc.notificationworker.provider;

import com.atc.common.event.NotificationRequestedEvent;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.BlockingStrategy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

@Service
public class MockProviderClient {

    private final RestClient restClient;
    private final Bucket rateLimitBucket;
    private final Duration rateLimitTimeout;

    public MockProviderClient(
            RestClient providerRestClient,
            Bucket providerRateLimitBucket,
            @Value("${notification.provider.rate-limiter.timeout-duration}") Duration rateLimitTimeout) {
        this.restClient = providerRestClient;
        this.rateLimitBucket = providerRateLimitBucket;
        this.rateLimitTimeout = rateLimitTimeout;
    }

    public SendNotificationResponse send(NotificationRequestedEvent event) {
        SendNotificationRequest request = toSendRequest(event);

        return executeRateLimited(() -> restClient.post()
                .uri("/api/notifications/send")
                .body(request)
                .retrieve()
                .body(SendNotificationResponse.class));
    }

    public List<SendNotificationResponse> sendBatch(List<NotificationRequestedEvent> events) {
        SendBatchRequest request = new SendBatchRequest();
        request.setNotifications(events.stream().map(this::toSendRequest).toList());

        SendBatchResponse response = executeRateLimited(() -> restClient.post()
                .uri("/api/notifications/send-batch")
                .body(request)
                .retrieve()
                .body(SendBatchResponse.class));
        return response.getResults();
    }

    private <T> T executeRateLimited(Supplier<T> call) {
        boolean acquired;
        try {
            acquired = rateLimitBucket.asBlocking().tryConsume(1, rateLimitTimeout, BlockingStrategy.PARKING);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProviderRateLimitTimeoutException(
                    "Interrupted while waiting for provider rate limit permit", e);
        }
        if (!acquired) {
            throw new ProviderRateLimitTimeoutException(
                    "Timed out waiting for provider rate limit permit after " + rateLimitTimeout);
        }
        return call.get();
    }

    private SendNotificationRequest toSendRequest(NotificationRequestedEvent event) {
        SendNotificationRequest request = new SendNotificationRequest();
        request.setNotificationId(event.getNotificationId());
        request.setCampaignId(event.getCampaignId());
        request.setUserId(event.getUserId());
        request.setTitle(event.getTitle());
        request.setBody(event.getBody());
        return request;
    }
}
