package com.atc.notificationworker.dlq;

import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterNotificationRepository extends JpaRepository<DeadLetterNotification, String> {
}
