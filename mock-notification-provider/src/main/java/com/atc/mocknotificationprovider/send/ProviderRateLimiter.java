package com.atc.mocknotificationprovider.send;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class ProviderRateLimiter {

    private final int limitPerSecond;

    private long currentWindowEpochSecond;
    private int requestsInWindow;

    public ProviderRateLimiter(@Value("${mock.provider.rate-limit.requests-per-second}") int limitPerSecond) {
        this.limitPerSecond = limitPerSecond;
    }

    public synchronized boolean tryAcquire() {
        long nowEpochSecond = Instant.now().getEpochSecond();
        if (nowEpochSecond != currentWindowEpochSecond) {
            currentWindowEpochSecond = nowEpochSecond;
            requestsInWindow = 0;
        }
        if (requestsInWindow >= limitPerSecond) {
            return false;
        }
        requestsInWindow++;
        return true;
    }
}
