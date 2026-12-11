package com.atc.notificationworker.idempotency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;

@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);

    private final ProcessedNotificationRepository repository;
    private final TransactionTemplate requiresNewTransactionTemplate;

    public IdempotencyService(ProcessedNotificationRepository repository, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.requiresNewTransactionTemplate = new TransactionTemplate(transactionManager);
        this.requiresNewTransactionTemplate.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
    }

    public ClaimResult tryClaim(String notificationId) {
        try {
            requiresNewTransactionTemplate.executeWithoutResult(status ->
                    repository.saveAndFlush(new ProcessedNotification(notificationId, Instant.now())));
            return ClaimResult.CLAIMED;
        } catch (DataIntegrityViolationException e) {
            return ClaimResult.DUPLICATE;
        } catch (DataAccessException | TransactionException e) {
            log.warn("Idempotency claim failed, outcome unknown [notificationId={}]", notificationId, e);
            return ClaimResult.UNAVAILABLE;
        }
    }

    public boolean releaseClaim(String notificationId) {
        try {
            requiresNewTransactionTemplate.executeWithoutResult(status ->
                    repository.deleteById(notificationId));
            return true;
        } catch (DataAccessException | TransactionException e) {
            log.error("Idempotency claim could not be released, notification may be lost [notificationId={}]",
                    notificationId, e);
            return false;
        }
    }
}
