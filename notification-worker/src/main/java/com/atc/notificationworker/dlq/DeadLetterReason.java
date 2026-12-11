package com.atc.notificationworker.dlq;

public enum DeadLetterReason {
    PERMANENT,
    RETRIES_EXHAUSTED
}
