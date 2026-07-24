package com.atc.trackingservice.stats;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Entity
@Table(name = "campaign_delivery_stats")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CampaignDeliveryStats {

    @Id
    @Column(name = "campaign_id")
    private String campaignId;

    @Column(name = "sent_count")
    private long sentCount;

    @Column(name = "delivered_count")
    private long deliveredCount;

    @Column(name = "failed_count")
    private long failedCount;

    @Column(name = "updated_at")
    private Instant updatedAt;
}
