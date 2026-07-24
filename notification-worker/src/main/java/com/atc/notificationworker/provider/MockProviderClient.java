package com.atc.notificationworker.provider;

import com.atc.common.event.NotificationRequestedEvent;
import io.github.resilience4j.ratelimiter.RateLimiter;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.util.List;

@Service
public class MockProviderClient {

    private final RestClient restClient;
    private final RateLimiter rateLimiter;

    public MockProviderClient(RestClient providerRestClient, RateLimiter providerRateLimiter) {
        this.restClient = providerRestClient;
        this.rateLimiter = providerRateLimiter;
    }

    public SendNotificationResponse send(NotificationRequestedEvent event) {
        SendNotificationRequest request = toSendRequest(event);

        return rateLimiter.executeSupplier(() -> restClient.post()
                .uri("/api/notifications/send")
                .body(request)
                .retrieve()
                .body(SendNotificationResponse.class));
    }

    public List<SendNotificationResponse> sendBatch(List<NotificationRequestedEvent> events) {
        SendBatchRequest request = new SendBatchRequest();
        request.setNotifications(events.stream().map(this::toSendRequest).toList());

        SendBatchResponse response = rateLimiter.executeSupplier(() -> restClient.post()
                .uri("/api/notifications/send-batch")
                .body(request)
                .retrieve()
                .body(SendBatchResponse.class));
        return response.getResults();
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
