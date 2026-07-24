package com.atc.trackingservice.stats;

import com.atc.common.event.DeliveryStatusEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DeliveryEventListener {

    private static final Logger log = LoggerFactory.getLogger(DeliveryEventListener.class);

    private final CampaignStatsService campaignStatsService;

    public DeliveryEventListener(CampaignStatsService campaignStatsService) {
        this.campaignStatsService = campaignStatsService;
    }

    @KafkaListener(topics = "delivery-events", groupId = "${spring.kafka.consumer.group-id}")
    public void onDeliveryStatus(DeliveryStatusEvent event) {
        campaignStatsService.recordEvent(event);
        log.info("Recorded delivery event [notificationId={}, campaignId={}, status={}]",
                event.getNotificationId(),
                event.getCampaignId(),
                event.getStatus());
    }
}
