package com.atc.notificationworker.idempotency;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.domain.Persistable;

import java.time.Instant;

@Entity
@Table(name = "processed_notifications")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedNotification implements Persistable<String> {

    @Id
    @Column(name = "notification_id")
    private String notificationId;

    @Column(name = "processed_at")
    private Instant processedAt;

    @Override
    public String getId() {
        return notificationId;
    }

    @Override
    public boolean isNew() {
        // Every save is a first-time idempotency claim, so it must always be
        // attempted as an INSERT (never a merge/UPDATE) even though the
        // assigned notificationId is non-null before saving.
        return true;
    }
}
