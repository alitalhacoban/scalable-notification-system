package com.atc.notificationworker.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxMessageRepository extends JpaRepository<OutboxMessage, Long> {

    /**
     * Locks the oldest pending rows for the calling transaction. SKIP LOCKED lets several
     * worker instances relay concurrently without ever picking up the same row twice.
     */
    @Query(value = "SELECT * FROM notification_outbox ORDER BY id LIMIT :limit FOR UPDATE SKIP LOCKED",
            nativeQuery = true)
    List<OutboxMessage> lockBatch(@Param("limit") int limit);
}
