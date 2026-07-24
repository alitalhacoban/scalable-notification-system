package com.atc.notificationworker.config;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class ProviderRateLimiterConfig {

    @Bean
    public RateLimiter providerRateLimiter(
            @Value("${notification.provider.rate-limiter.limit-for-period}") int limitForPeriod,
            @Value("${notification.provider.rate-limiter.limit-refresh-period}") Duration limitRefreshPeriod,
            @Value("${notification.provider.rate-limiter.timeout-duration}") Duration timeoutDuration) {
        RateLimiterConfig config = RateLimiterConfig.custom()
                .limitForPeriod(limitForPeriod)
                .limitRefreshPeriod(limitRefreshPeriod)
                .timeoutDuration(timeoutDuration)
                .build();
        return RateLimiter.of("mock-notification-provider", config);
    }
}
