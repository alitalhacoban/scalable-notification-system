package com.atc.notificationworker.config;

import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.BucketConfiguration;
import io.github.bucket4j.distributed.ExpirationAfterWriteStrategy;
import io.github.bucket4j.distributed.proxy.ProxyManager;
import io.github.bucket4j.redis.lettuce.cas.LettuceBasedProxyManager;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class ProviderRateLimiterConfig {

    @Bean(destroyMethod = "shutdown")
    public RedisClient providerRedisClient(
            @Value("${spring.data.redis.host}") String host,
            @Value("${spring.data.redis.port}") int port) {
        RedisURI uri = RedisURI.builder()
                .withHost(host)
                .withPort(port)
                // Lettuce's default command timeout is minutes-long; a Redis outage would
                // otherwise stall the Kafka batch listener thread past max.poll.interval.ms.
                .withTimeout(Duration.ofSeconds(2))
                .build();
        return RedisClient.create(uri);
    }

    @Bean(destroyMethod = "close")
    public StatefulRedisConnection<String, byte[]> providerRedisConnection(RedisClient redisClient) {
        return redisClient.connect(RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE));
    }

    @Bean
    public ProxyManager<String> providerRateLimiterProxyManager(
            StatefulRedisConnection<String, byte[]> connection) {
        return LettuceBasedProxyManager.builderFor(connection)
                .withExpirationStrategy(
                        ExpirationAfterWriteStrategy.basedOnTimeForRefillingBucketUpToMax(Duration.ofMinutes(1)))
                .build();
    }

    @Bean
    public Bucket providerRateLimitBucket(
            ProxyManager<String> proxyManager,
            @Value("${notification.provider.rate-limiter.limit-for-period}") int limitForPeriod,
            @Value("${notification.provider.rate-limiter.limit-refresh-period}") Duration limitRefreshPeriod,
            @Value("${notification.provider.rate-limiter.redis-key}") String key) {
        BucketConfiguration configuration = BucketConfiguration.builder()
                .addLimit(limit -> limit.capacity(limitForPeriod)
                        // Interval refill: the whole allowance renews at once at the end of
                        // each period, matching the previous Resilience4j semantics (as
                        // opposed to greedy refill, which trickles tokens in continuously).
                        .refillIntervally(limitForPeriod, limitRefreshPeriod))
                .build();
        return proxyManager.getProxy(key, () -> configuration);
    }
}
