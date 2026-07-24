package com.atc.notificationworker.idempotency;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedNotificationRepository extends JpaRepository<ProcessedNotification, String> {
}
