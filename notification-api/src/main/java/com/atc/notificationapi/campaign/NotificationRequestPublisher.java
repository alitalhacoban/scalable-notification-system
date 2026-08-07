package com.atc.notificationapi.campaign;

import com.atc.common.event.NotificationRequestedEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class NotificationRequestPublisher {

    private final KafkaTemplate<String, NotificationRequestedEvent> kafkaTemplate;
    private final String topic;

    public NotificationRequestPublisher(
            KafkaTemplate<String, NotificationRequestedEvent> kafkaTemplate,
            @Value("${notification.kafka.notification-requests.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public CampaignResponse publish(CampaignRequest request) {
        List<String> userIds = request.getUserIds();
        if (userIds == null || userIds.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userIds must not be empty");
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

        for (String userId : userIds) {
            NotificationRequestedEvent event = new NotificationRequestedEvent();
            event.setNotificationId(UUID.randomUUID().toString());
            event.setCampaignId(campaignId);
            event.setUserId(userId);
            event.setTitle(request.getTitle());
            event.setBody(request.getBody());
            event.setRequestedAt(requestedAt);

            kafkaTemplate.send(topic, event.getNotificationId(), event);
        }

        return new CampaignResponse(campaignId, userIds.size(), requestedAt);
    }
}
