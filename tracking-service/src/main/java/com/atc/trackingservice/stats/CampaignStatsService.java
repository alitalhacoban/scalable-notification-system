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
        CampaignDeliveryStats stats = repository.findById(event.getCampaignId())
                .orElseGet(() -> new CampaignDeliveryStats(event.getCampaignId(), 0, 0, 0, event.getOccurredAt()));

        switch (event.getStatus()) {
            case "SENT" -> stats.setSentCount(stats.getSentCount() + 1);
            case "DELIVERED" -> stats.setDeliveredCount(stats.getDeliveredCount() + 1);
            case "FAILED" -> stats.setFailedCount(stats.getFailedCount() + 1);
            default -> throw new IllegalArgumentException("Unknown delivery status: " + event.getStatus());
        }
        stats.setUpdatedAt(Instant.now());

        repository.save(stats);
    }
}
