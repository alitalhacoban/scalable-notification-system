package com.atc.notificationworker.consumer;

public class RetryQueueUnavailableException extends RuntimeException {

    public RetryQueueUnavailableException(int count) {
        super(count + " notification(s) could not be written to the retry/DLQ outbox; batch will be redelivered");
    }
}
