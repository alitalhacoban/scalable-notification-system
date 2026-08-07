package com.atc.trackingservice.stats;

import com.atc.common.event.DeliveryStatusEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class CampaignStatsService {

    private final CampaignDeliveryStatsRepository repository;

    public CampaignStatsService(CampaignDeliveryStatsRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public void recordEvent(DeliveryStatusEvent event) {
        Instant now = Instant.now();
        switch (event.getStatus()) {
            case "SENT" -> repository.incrementSentCount(event.getCampaignId(), now);
            case "DELIVERED" -> repository.incrementDeliveredCount(event.getCampaignId(), now);
            case "FAILED" -> repository.incrementFailedCount(event.getCampaignId(), now);
            default -> throw new IllegalArgumentException("Unknown delivery status: " + event.getStatus());
        }
    }
}
