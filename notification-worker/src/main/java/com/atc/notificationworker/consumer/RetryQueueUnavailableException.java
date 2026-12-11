package com.atc.notificationworker.consumer;

public class RetryQueueUnavailableException extends RuntimeException {

    public RetryQueueUnavailableException(int count) {
        super(count + " notification(s) could not be queued for retry; batch will be redelivered");
    }
}
