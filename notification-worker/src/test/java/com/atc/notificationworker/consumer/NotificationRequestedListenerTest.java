package com.atc.notificationworker.consumer;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.idempotency.ClaimResult;
import com.atc.notificationworker.idempotency.IdempotencyService;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.provider.ProviderErrorClassifier;
import com.atc.notificationworker.provider.SendNotificationResponse;
import com.atc.notificationworker.retry.RetryPublisher;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NotificationRequestedListenerTest {

    private final IdempotencyService idempotencyService = mock(IdempotencyService.class);
    private final MockProviderClient providerClient = mock(MockProviderClient.class);
    private final RetryPublisher retryPublisher = mock(RetryPublisher.class);
    private final NotificationRequestedListener listener =
            new NotificationRequestedListener(idempotencyService, providerClient, retryPublisher, new ProviderErrorClassifier());

    @Test
    void claimFailureRoutesOnlyThatEventToRetryAndDoesNotFailBatch() {
        NotificationRequestedEvent claimed = event("n-1");
        NotificationRequestedEvent unavailable = event("n-2");
        NotificationRequestedEvent duplicate = event("n-3");

        when(idempotencyService.tryClaim("n-1")).thenReturn(ClaimResult.CLAIMED);
        when(idempotencyService.tryClaim("n-2")).thenReturn(ClaimResult.UNAVAILABLE);
        when(idempotencyService.tryClaim("n-3")).thenReturn(ClaimResult.DUPLICATE);
        when(providerClient.sendBatch(List.of(claimed)))
                .thenReturn(List.of(new SendNotificationResponse("n-1", "SENT", "p-1", Instant.now(), null, null)));

        assertThatCode(() -> listener.onNotificationRequested(List.of(claimed, unavailable, duplicate)))
                .doesNotThrowAnyException();

        verify(providerClient).sendBatch(List.of(claimed));
        verify(retryPublisher).publishRetry(eq(unavailable), eq(1), anyString());
        verify(retryPublisher, never()).publishRetry(eq(claimed), anyInt(), any());
        verify(retryPublisher, never()).publishRetry(eq(duplicate), anyInt(), any());
    }

    @Test
    void allClaimsUnavailableSkipsProviderCall() {
        NotificationRequestedEvent e1 = event("n-1");
        when(idempotencyService.tryClaim("n-1")).thenReturn(ClaimResult.UNAVAILABLE);

        listener.onNotificationRequested(List.of(e1));

        verify(providerClient, never()).sendBatch(any());
        verify(retryPublisher).publishRetry(eq(e1), eq(1), anyString());
    }

    @Test
    void retryPublishFailureOnUnavailableClaimSendsRestThenReleasesAndFailsBatch() {
        NotificationRequestedEvent unavailable = event("n-1");
        NotificationRequestedEvent claimed = event("n-2");
        when(idempotencyService.tryClaim("n-1")).thenReturn(ClaimResult.UNAVAILABLE);
        when(idempotencyService.tryClaim("n-2")).thenReturn(ClaimResult.CLAIMED);
        doThrow(new KafkaException("broker unavailable"))
                .when(retryPublisher).publishRetry(eq(unavailable), anyInt(), any());
        when(providerClient.sendBatch(List.of(claimed)))
                .thenReturn(List.of(new SendNotificationResponse("n-2", "SENT", "p-2", Instant.now(), null, null)));

        assertThatThrownBy(() -> listener.onNotificationRequested(List.of(unavailable, claimed)))
                .isInstanceOf(RetryQueueUnavailableException.class);

        verify(providerClient).sendBatch(List.of(claimed));
        verify(idempotencyService).releaseClaim("n-1");
        verify(idempotencyService, never()).releaseClaim("n-2");
    }

    @Test
    void retryPublishFailureForFailedItemDoesNotRequeueSentItems() {
        NotificationRequestedEvent sent = event("n-1");
        NotificationRequestedEvent failed = event("n-2");
        when(idempotencyService.tryClaim(anyString())).thenReturn(ClaimResult.CLAIMED);
        when(providerClient.sendBatch(List.of(sent, failed))).thenReturn(List.of(
                new SendNotificationResponse("n-1", "SENT", "p-1", Instant.now(), null, null),
                new SendNotificationResponse("n-2", "FAILED", null, null, "boom", null)));
        doThrow(new KafkaException("broker unavailable"))
                .when(retryPublisher).publishRetry(eq(failed), anyInt(), any());

        assertThatThrownBy(() -> listener.onNotificationRequested(List.of(sent, failed)))
                .isInstanceOf(RetryQueueUnavailableException.class);

        verify(retryPublisher, never()).publishRetry(eq(sent), anyInt(), any());
        verify(idempotencyService).releaseClaim("n-2");
        verify(idempotencyService, never()).releaseClaim("n-1");
    }

    @Test
    void successfulRetryPublishReleasesNothing() {
        NotificationRequestedEvent e1 = event("n-1");
        when(idempotencyService.tryClaim("n-1")).thenReturn(ClaimResult.UNAVAILABLE);

        listener.onNotificationRequested(List.of(e1));

        verify(idempotencyService, never()).releaseClaim(anyString());
    }

    @Test
    void permanentItemFailureGoesStraightToDlqWhileTransientOneIsRetried() {
        NotificationRequestedEvent permanent = event("n-1");
        NotificationRequestedEvent transientFailure = event("n-2");
        when(idempotencyService.tryClaim(anyString())).thenReturn(ClaimResult.CLAIMED);
        when(providerClient.sendBatch(List.of(permanent, transientFailure))).thenReturn(List.of(
                new SendNotificationResponse("n-1", "FAILED", null, null, "invalid device token", 422),
                new SendNotificationResponse("n-2", "FAILED", null, null, "unavailable", 503)));

        listener.onNotificationRequested(List.of(permanent, transientFailure));

        verify(retryPublisher).publishPermanentFailure(permanent, 0, "invalid device token");
        verify(retryPublisher, never()).publishRetry(eq(permanent), anyInt(), any());
        verify(retryPublisher).publishRetry(transientFailure, 1, "unavailable");
        verify(retryPublisher, never()).publishPermanentFailure(eq(transientFailure), anyInt(), any());
    }

    @Test
    void dlqPublishFailureForPermanentItemReleasesClaimAndFailsBatch() {
        NotificationRequestedEvent permanent = event("n-1");
        when(idempotencyService.tryClaim("n-1")).thenReturn(ClaimResult.CLAIMED);
        when(providerClient.sendBatch(List.of(permanent))).thenReturn(List.of(
                new SendNotificationResponse("n-1", "FAILED", null, null, "invalid device token", 422)));
        doThrow(new KafkaException("broker unavailable"))
                .when(retryPublisher).publishPermanentFailure(eq(permanent), anyInt(), any());

        assertThatThrownBy(() -> listener.onNotificationRequested(List.of(permanent)))
                .isInstanceOf(RetryQueueUnavailableException.class);

        verify(idempotencyService).releaseClaim("n-1");
    }

    private static NotificationRequestedEvent event(String id) {
        NotificationRequestedEvent event = new NotificationRequestedEvent();
        event.setNotificationId(id);
        event.setCampaignId("campaign");
        event.setUserId("user-" + id);
        return event;
    }
}
