package com.atc.notificationworker.dlq;

/** Why a notification ended up in the DLQ. */
public enum DeadLetterReason {
    /** The provider rejected it with a non-retryable error (e.g. 4xx); no further retries were attempted. */
    PERMANENT,
    /** Transient failures persisted past notification.worker.retry.max-retries. */
    RETRIES_EXHAUSTED
}
