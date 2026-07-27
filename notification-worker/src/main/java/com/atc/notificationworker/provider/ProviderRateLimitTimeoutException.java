package com.atc.notificationworker.provider;

public class ProviderRateLimitTimeoutException extends RuntimeException {

    public ProviderRateLimitTimeoutException(String message) {
        super(message);
    }

    public ProviderRateLimitTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
