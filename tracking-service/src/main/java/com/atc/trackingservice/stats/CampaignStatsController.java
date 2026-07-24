package com.atc.trackingservice.stats;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/campaigns")
public class CampaignStatsController {

    private final CampaignDeliveryStatsRepository repository;

    public CampaignStatsController(CampaignDeliveryStatsRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/{campaignId}/stats")
    public CampaignStatsResponse getStats(@PathVariable String campaignId) {
        CampaignDeliveryStats stats = repository.findById(campaignId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "no stats for campaignId " + campaignId));

        return new CampaignStatsResponse(
                stats.getCampaignId(),
                stats.getSentCount(),
                stats.getDeliveredCount(),
                stats.getFailedCount());
    }
}
