package com.atc.trackingservice.stats;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;

public interface CampaignDeliveryStatsRepository extends JpaRepository<CampaignDeliveryStats, String> {

    @Modifying
    @Query(value = """
            INSERT INTO campaign_delivery_stats (campaign_id, sent_count, delivered_count, failed_count, updated_at)
            VALUES (:campaignId, 1, 0, 0, :updatedAt)
            ON CONFLICT (campaign_id) DO UPDATE
            SET sent_count = campaign_delivery_stats.sent_count + 1,
                updated_at = :updatedAt
            """, nativeQuery = true)
    void incrementSentCount(@Param("campaignId") String campaignId, @Param("updatedAt") Instant updatedAt);

    @Modifying
    @Query(value = """
            INSERT INTO campaign_delivery_stats (campaign_id, sent_count, delivered_count, failed_count, updated_at)
            VALUES (:campaignId, 0, 1, 0, :updatedAt)
            ON CONFLICT (campaign_id) DO UPDATE
            SET delivered_count = campaign_delivery_stats.delivered_count + 1,
                updated_at = :updatedAt
            """, nativeQuery = true)
    void incrementDeliveredCount(@Param("campaignId") String campaignId, @Param("updatedAt") Instant updatedAt);

    @Modifying
    @Query(value = """
            INSERT INTO campaign_delivery_stats (campaign_id, sent_count, delivered_count, failed_count, updated_at)
            VALUES (:campaignId, 0, 0, 1, :updatedAt)
            ON CONFLICT (campaign_id) DO UPDATE
            SET failed_count = campaign_delivery_stats.failed_count + 1,
                updated_at = :updatedAt
            """, nativeQuery = true)
    void incrementFailedCount(@Param("campaignId") String campaignId, @Param("updatedAt") Instant updatedAt);
}
