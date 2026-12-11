package com.atc.notificationworker.outbox;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;

@Service
public class OutboxWriter {

    private final OutboxMessageRepository repository;
    private final TransactionTemplate requiresNewTransactionTemplate;

    public OutboxWriter(OutboxMessageRepository repository, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.requiresNewTransactionTemplate = new TransactionTemplate(transactionManager);
        this.requiresNewTransactionTemplate.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Durably records a message for OutboxRelay to publish. Commits in its own transaction
     * before returning, so once this returns normally the message can no longer be lost;
     * a DB failure propagates as a RuntimeException for the caller to handle.
     */
    public void enqueue(String topic, String key, NotificationRetryEvent event) {
        OutboxMessage message = new OutboxMessage(topic, key, OutboxPayloadCodec.encode(event), Instant.now());
        requiresNewTransactionTemplate.executeWithoutResult(status -> repository.save(message));
    }
}
