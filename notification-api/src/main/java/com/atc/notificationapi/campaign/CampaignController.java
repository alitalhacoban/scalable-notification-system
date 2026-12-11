package com.atc.notificationapi.campaign;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/campaigns")
public class CampaignController {

    private final NotificationRequestPublisher publisher;

    public CampaignController(NotificationRequestPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping
    public ResponseEntity<CampaignResponse> sendCampaign(@RequestBody CampaignRequest request) {
        CampaignResponse response = publisher.publish(request);
        // 503 if anything wasn't acked: the client should retry the same request; notification IDs are
        // deterministic per campaignId+userId, so already-published events are deduplicated by the worker.
        HttpStatus status = response.getFailedCount() == 0 ? HttpStatus.ACCEPTED : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(status).body(response);
    }
}
