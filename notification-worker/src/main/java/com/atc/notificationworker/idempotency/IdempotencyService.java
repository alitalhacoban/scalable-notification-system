package com.atc.notificationworker.idempotency;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;

@Service
public class IdempotencyService {

    private final ProcessedNotificationRepository repository;
    private final TransactionTemplate requiresNewTransactionTemplate;

    public IdempotencyService(ProcessedNotificationRepository repository, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.requiresNewTransactionTemplate = new TransactionTemplate(transactionManager);
        this.requiresNewTransactionTemplate.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
    }

    public boolean tryMarkProcessed(String notificationId) {
        try {
            requiresNewTransactionTemplate.executeWithoutResult(status ->
                    repository.saveAndFlush(new ProcessedNotification(notificationId, Instant.now())));
            return true;
        } catch (DataIntegrityViolationException e) {
            return false;
        }
    }
}
