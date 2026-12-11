package com.atc.notificationworker.provider;

/**
 * Whether retrying a failed provider call can change its outcome. TRANSIENT failures
 * (5xx, 408, 429, network errors, rate-limit permit timeouts) go through the retry
 * topic; PERMANENT ones (any other 4xx, e.g. 422 invalid device token) would fail the
 * same way on every attempt, so they go straight to the DLQ.
 */
public enum FailureType {
    TRANSIENT,
    PERMANENT
}
