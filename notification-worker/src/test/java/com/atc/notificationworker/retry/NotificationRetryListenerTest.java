package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.provider.MockProviderClient;
import com.atc.notificationworker.provider.ProviderErrorClassifier;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatusCode;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

import java.time.Duration;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NotificationRetryListenerTest {

    private static final int MAX_RETRIES = 5;

    private final MockProviderClient providerClient = mock(MockProviderClient.class);
    private final RetryPublisher retryPublisher = mock(RetryPublisher.class);
    private final NotificationRetryListener listener = new NotificationRetryListener(
            providerClient, retryPublisher, new ProviderErrorClassifier(), MAX_RETRIES);

    private final NotificationRequestedEvent notification = notification();

    NotificationRetryListenerTest() {
        when(retryPublisher.computeBackoff(anyInt())).thenReturn(Duration.ZERO);
    }

    @Test
    void permanentErrorGoesToDlqWithoutRequeue() throws InterruptedException {
        when(providerClient.send(notification)).thenThrow(
                HttpClientErrorException.create(HttpStatusCode.valueOf(422), "Unprocessable", null, null, null));

        listener.onRetry(new NotificationRetryEvent(notification, 1, "boom"));

        verify(retryPublisher).publishPermanentFailure(eq(notification), eq(1), anyString());
        verify(retryPublisher, never()).publishRetry(any(), anyInt(), any());
        verify(retryPublisher, never()).publishRetriesExhausted(any(), anyInt(), any());
    }

    @Test
    void transientErrorIsRequeuedWhileRetriesRemain() throws InterruptedException {
        when(providerClient.send(notification)).thenThrow(
                HttpServerErrorException.create(HttpStatusCode.valueOf(503), "Unavailable", null, null, null));

        listener.onRetry(new NotificationRetryEvent(notification, 1, "boom"));

        verify(retryPublisher).publishRetry(eq(notification), eq(2), anyString());
        verify(retryPublisher, never()).publishPermanentFailure(any(), anyInt(), any());
    }

    @Test
    void transientErrorOnLastAttemptIsDeadLetteredAsRetriesExhausted() throws InterruptedException {
        when(providerClient.send(notification)).thenThrow(
                HttpServerErrorException.create(HttpStatusCode.valueOf(503), "Unavailable", null, null, null));

        listener.onRetry(new NotificationRetryEvent(notification, MAX_RETRIES, "boom"));

        verify(retryPublisher).publishRetriesExhausted(eq(notification), eq(MAX_RETRIES), anyString());
        verify(retryPublisher, never()).publishRetry(any(), anyInt(), any());
    }

    private static NotificationRequestedEvent notification() {
        NotificationRequestedEvent event = new NotificationRequestedEvent();
        event.setNotificationId("n-1");
        event.setCampaignId("campaign");
        event.setUserId("invalid-token-user");
        return event;
    }
}
