package com.atc.notificationworker.dlq;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Entity
@Table(name = "dead_letter_notifications")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DeadLetterNotification {

    @Id
    @Column(name = "notification_id")
    private String notificationId;

    @Column(name = "campaign_id")
    private String campaignId;

    @Column(name = "user_id")
    private String userId;

    @Column(name = "title")
    private String title;

    @Column(name = "body")
    private String body;

    @Column(name = "requested_at")
    private Instant requestedAt;

    @Column(name = "retry_count")
    private int retryCount;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "failed_at")
    private Instant failedAt;

    @Enumerated(EnumType.STRING)
    @Column(name = "failure_type", nullable = false)
    private DeadLetterReason failureType;
}
