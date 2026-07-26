package com.atc.notificationworker.dlq;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.provider.MockProviderClient;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/api/dlq")
public class DeadLetterController {

    private final DeadLetterNotificationRepository repository;
    private final MockProviderClient providerClient;

    public DeadLetterController(DeadLetterNotificationRepository repository, MockProviderClient providerClient) {
        this.repository = repository;
        this.providerClient = providerClient;
    }

    @GetMapping
    public List<DeadLetterNotification> list() {
        return repository.findAll();
    }

    @PostMapping("/{notificationId}/reprocess")
    public void reprocess(@PathVariable String notificationId) {
        DeadLetterNotification entry = repository.findById(notificationId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "no DLQ entry for notificationId " + notificationId));

        NotificationRequestedEvent notification = new NotificationRequestedEvent();
        notification.setNotificationId(entry.getNotificationId());
        notification.setCampaignId(entry.getCampaignId());
        notification.setUserId(entry.getUserId());
        notification.setTitle(entry.getTitle());
        notification.setBody(entry.getBody());
        notification.setRequestedAt(entry.getRequestedAt());

        try {
            providerClient.send(notification);
        } catch (Exception e) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "reprocessing failed: " + e.getMessage(), e);
        }

        repository.deleteById(notificationId);
    }
}
