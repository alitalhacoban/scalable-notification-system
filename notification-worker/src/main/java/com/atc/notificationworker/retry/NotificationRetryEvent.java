package com.atc.notificationworker.retry;

import com.atc.common.event.NotificationRequestedEvent;
import com.atc.notificationworker.dlq.DeadLetterReason;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class NotificationRetryEvent {

    @JsonProperty("notification")
    private NotificationRequestedEvent notification;

    @JsonProperty("retryCount")
    private int retryCount;

    @JsonProperty("lastError")
    private String lastError;

    /** Set only on DLQ messages; null on retry-topic messages and on DLQ messages from older workers. */
    @JsonProperty("failureType")
    private DeadLetterReason failureType;

    public NotificationRetryEvent(NotificationRequestedEvent notification, int retryCount, String lastError) {
        this(notification, retryCount, lastError, null);
    }
}
