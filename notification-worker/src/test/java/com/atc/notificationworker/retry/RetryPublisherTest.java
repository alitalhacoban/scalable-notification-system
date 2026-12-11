package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.dlq.DeadLetterReason;
import com.atc.notificationworker.outbox.OutboxWriter;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class RetryPublisherTest {

    private static final String RETRY_TOPIC = "notification-retries";
    private static final String DLQ_TOPIC = "notification-dlq";

    private final OutboxWriter outboxWriter = mock(OutboxWriter.class);
    private final RetryPublisher publisher = new RetryPublisher(
            outboxWriter, RETRY_TOPIC, DLQ_TOPIC, Duration.ofSeconds(1), Duration.ofSeconds(30));

    private final NotificationRequestedEvent notification = notification();

    @Test
    void retryIsWrittenToOutboxForRetryTopic() {
        publisher.publishRetry(notification, 2, "boom");

        NotificationRetryEvent event = captureEnqueued(RETRY_TOPIC);
        assertThat(event.getNotification()).isEqualTo(notification);
        assertThat(event.getRetryCount()).isEqualTo(2);
        assertThat(event.getLastError()).isEqualTo("boom");
        assertThat(event.getFailureType()).isNull();
    }

    @Test
    void retriesExhaustedIsWrittenToOutboxForDlq() {
        publisher.publishRetriesExhausted(notification, 5, "still failing");

        NotificationRetryEvent event = captureEnqueued(DLQ_TOPIC);
        assertThat(event.getRetryCount()).isEqualTo(5);
        assertThat(event.getFailureType()).isEqualTo(DeadLetterReason.RETRIES_EXHAUSTED);
    }

    @Test
    void permanentFailureIsWrittenToOutboxForDlq() {
        publisher.publishPermanentFailure(notification, 0, "invalid device token");

        NotificationRetryEvent event = captureEnqueued(DLQ_TOPIC);
        assertThat(event.getFailureType()).isEqualTo(DeadLetterReason.PERMANENT);
    }

    @Test
    void outboxWriteFailurePropagatesSynchronously() {
        doThrow(new IllegalStateException("db down")).when(outboxWriter).enqueue(anyString(), anyString(), any());

        assertThatThrownBy(() -> publisher.publishRetry(notification, 1, "boom"))
                .isInstanceOf(IllegalStateException.class);
    }

    private NotificationRetryEvent captureEnqueued(String expectedTopic) {
        ArgumentCaptor<NotificationRetryEvent> captor = ArgumentCaptor.forClass(NotificationRetryEvent.class);
        verify(outboxWriter).enqueue(eq(expectedTopic), eq(notification.getNotificationId()), captor.capture());
        return captor.getValue();
    }

    private static NotificationRequestedEvent notification() {
        NotificationRequestedEvent event = new NotificationRequestedEvent();
        event.setNotificationId("n-1");
        event.setCampaignId("campaign");
        event.setUserId("user-1");
        return event;
    }
}
