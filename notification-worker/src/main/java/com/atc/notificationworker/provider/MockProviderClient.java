package com.atc.notificationworker.provider;

import com.atc.common.event.NotificationRequestedEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

@Service
public class MockProviderClient {

    private final RestClient restClient;

    public MockProviderClient(RestClient providerRestClient) {
        this.restClient = providerRestClient;
    }

    public SendNotificationResponse send(NotificationRequestedEvent event) {
        SendNotificationRequest request = new SendNotificationRequest();
        request.setNotificationId(event.getNotificationId());
        request.setCampaignId(event.getCampaignId());
        request.setUserId(event.getUserId());
        request.setTitle(event.getTitle());
        request.setBody(event.getBody());

        return restClient.post()
                .uri("/api/notifications/send")
                .body(request)
                .retrieve()
                .body(SendNotificationResponse.class);
    }
}
