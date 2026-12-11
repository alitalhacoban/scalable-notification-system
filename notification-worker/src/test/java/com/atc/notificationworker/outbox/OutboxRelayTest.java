package com.atc.notificationworker.outbox;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.dlq.DeadLetterReason;
import com.atc.notificationworker.retry.NotificationRetryEvent;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionOperations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxRelayTest {

    private static final int BATCH_SIZE = 100;

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
    private final OutboxMessageRepository repository = mock(OutboxMessageRepository.class);
    private final OutboxRelay relay = new OutboxRelay(
            repository, kafkaTemplate, TransactionOperations.withoutTransaction(), BATCH_SIZE, Duration.ofSeconds(1));

    @Test
    void ackedMessageIsPublishedAsObjectAndDeleted() {
        OutboxMessage message = message(1L, "n-1", "notification-dlq");
        when(repository.lockBatch(BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(acked());

        relay.relay();

        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(kafkaTemplate).send(eq("notification-dlq"), eq("n-1"), payload.capture());
        assertThat(payload.getValue()).isInstanceOf(NotificationRetryEvent.class);
        NotificationRetryEvent event = (NotificationRetryEvent) payload.getValue();
        assertThat(event.getNotification().getNotificationId()).isEqualTo("n-1");
        assertThat(event.getFailureType()).isEqualTo(DeadLetterReason.PERMANENT);

        verify(repository).deleteAll(List.of(message));
        verify(repository, never()).save(any());
    }

    @Test
    void failedAckKeepsRowAndRecordsAttempt() {
        OutboxMessage ok = message(1L, "n-1", "notification-retries");
        OutboxMessage failing = message(2L, "n-2", "notification-retries");
        when(repository.lockBatch(BATCH_SIZE)).thenReturn(List.of(ok, failing));
        when(kafkaTemplate.send(anyString(), eq("n-1"), any())).thenReturn(acked());
        when(kafkaTemplate.send(anyString(), eq("n-2"), any()))
                .thenReturn(CompletableFuture.failedFuture(new KafkaException("broker unavailable")));

        relay.relay();

        verify(repository).deleteAll(List.of(ok));
        verify(repository).save(failing);
        assertThat(failing.getAttempts()).isEqualTo(1);
        assertThat(failing.getLastError()).contains("broker unavailable");
    }

    @Test
    void synchronousSendFailureIsRecordedNotThrown() {
        OutboxMessage message = message(1L, "n-1", "notification-retries");
        when(repository.lockBatch(BATCH_SIZE)).thenReturn(List.of(message));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenThrow(new KafkaException("buffer full"));

        relay.relay();

        verify(repository).deleteAll(List.of());
        assertThat(message.getAttempts()).isEqualTo(1);
        assertThat(message.getLastError()).contains("buffer full");
    }

    @Test
    void emptyOutboxSendsNothing() {
        when(repository.lockBatch(BATCH_SIZE)).thenReturn(List.of());

        relay.relay();

        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    private static CompletableFuture<SendResult<String, Object>> acked() {
        return CompletableFuture.completedFuture(null);
    }

    private static OutboxMessage message(long id, String notificationId, String topic) {
        NotificationRequestedEvent notification = new NotificationRequestedEvent();
        notification.setNotificationId(notificationId);
        notification.setCampaignId("campaign");
        notification.setUserId("user-1");
        notification.setRequestedAt(Instant.parse("2026-12-11T10:00:00Z"));
        NotificationRetryEvent event = new NotificationRetryEvent(notification, 0, "boom", DeadLetterReason.PERMANENT);

        OutboxMessage message = new OutboxMessage(topic, notificationId, OutboxPayloadCodec.encode(event), Instant.now());
        message.setId(id);
        return message;
    }
}
