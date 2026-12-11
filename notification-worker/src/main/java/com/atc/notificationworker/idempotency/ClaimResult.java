package com.atc.notificationworker.idempotency;

public enum ClaimResult {
    CLAIMED,
    DUPLICATE,
    UNAVAILABLE
}
