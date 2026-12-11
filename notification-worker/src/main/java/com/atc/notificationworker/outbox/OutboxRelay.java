package com.atc.notificationworker.outbox;

import com.atc.notificationworker.retry.NotificationRetryEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Publishes pending outbox rows to Kafka and deletes each row only after the broker has
 * acked it. Delivery is at-least-once: a crash between the ack and the commit re-publishes
 * those rows on the next pass.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxMessageRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final TransactionOperations transactionOperations;
    private final int batchSize;
    private final Duration sendTimeout;

    @Autowired
    public OutboxRelay(
            OutboxMessageRepository repository,
            KafkaTemplate<String, Object> kafkaTemplate,
            PlatformTransactionManager transactionManager,
            @Value("${notification.worker.outbox.batch-size}") int batchSize,
            @Value("${notification.worker.outbox.send-timeout}") Duration sendTimeout) {
        this(repository, kafkaTemplate, new TransactionTemplate(transactionManager), batchSize, sendTimeout);
    }

    OutboxRelay(
            OutboxMessageRepository repository,
            KafkaTemplate<String, Object> kafkaTemplate,
            TransactionOperations transactionOperations,
            int batchSize,
            Duration sendTimeout) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionOperations = transactionOperations;
        this.batchSize = batchSize;
        this.sendTimeout = sendTimeout;
    }

    @Scheduled(fixedDelayString = "${notification.worker.outbox.poll-interval}")
    public void relay() {
        try {
            transactionOperations.executeWithoutResult(status -> relayBatch());
        } catch (RuntimeException e) {
            log.warn("Outbox relay pass failed, will retry on next poll", e);
        }
    }

    /** Runs inside one transaction so the rows stay locked until their outcome is recorded. */
    private void relayBatch() {
        List<OutboxMessage> batch = repository.lockBatch(batchSize);
        if (batch.isEmpty()) {
            return;
        }

        List<InFlight> inFlight = new ArrayList<>(batch.size());
        for (OutboxMessage message : batch) {
            try {
                NotificationRetryEvent event = OutboxPayloadCodec.decode(message.getPayload());
                inFlight.add(new InFlight(message, kafkaTemplate.send(message.getTopic(), message.getMessageKey(), event)));
            } catch (RuntimeException e) {
                inFlight.add(new InFlight(message, CompletableFuture.failedFuture(e)));
            }
        }

        long deadline = System.nanoTime() + sendTimeout.toNanos();
        List<OutboxMessage> published = new ArrayList<>();
        for (InFlight entry : inFlight) {
            OutboxMessage message = entry.message();
            try {
                entry.ack().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                published.add(message);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                recordFailure(message, e);
            } catch (Exception e) {
                recordFailure(message, e);
            }
        }

        repository.deleteAll(published);
        int failedCount = batch.size() - published.size();
        if (failedCount > 0) {
            log.warn("Outbox relay pass finished with failures [published={}, failed={}]", published.size(), failedCount);
        } else {
            log.debug("Outbox relay pass finished [published={}]", published.size());
        }
    }

    private void recordFailure(OutboxMessage message, Exception e) {
        Throwable cause = e.getCause() != null ? e.getCause() : e;
        message.setAttempts(message.getAttempts() + 1);
        message.setLastError(cause.toString());
        repository.save(message);
        log.warn("Failed to publish outbox message [id={}, topic={}, key={}, attempts={}]",
                message.getId(), message.getTopic(), message.getMessageKey(), message.getAttempts(), cause);
    }

    private record InFlight(OutboxMessage message, CompletableFuture<SendResult<String, Object>> ack) {
    }
}
