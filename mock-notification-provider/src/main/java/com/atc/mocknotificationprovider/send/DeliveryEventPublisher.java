package com.atc.mocknotificationprovider.send;

import com.atc.common.event.DeliveryStatusEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Service
public class DeliveryEventPublisher {

    private static final String TOPIC = "delivery-events";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final double failureRate;
    private final long minDelayMs;
    private final long maxDelayMs;

    public DeliveryEventPublisher(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${mock.provider.delivery.failure-rate}") double failureRate,
            @Value("${mock.provider.delivery.min-delay-ms}") long minDelayMs,
            @Value("${mock.provider.delivery.max-delay-ms}") long maxDelayMs) {
        this.kafkaTemplate = kafkaTemplate;
        this.failureRate = failureRate;
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    public void publish(String notificationId, String campaignId, String userId) {
        publishEvent(notificationId, campaignId, userId, "SENT");

        long delayMs = ThreadLocalRandom.current().nextLong(minDelayMs, maxDelayMs + 1);
        String finalStatus = ThreadLocalRandom.current().nextDouble() < failureRate ? "FAILED" : "DELIVERED";
        CompletableFuture.runAsync(
                () -> publishEvent(notificationId, campaignId, userId, finalStatus),
                CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS));
    }

    private void publishEvent(String notificationId, String campaignId, String userId, String status) {
        DeliveryStatusEvent event = new DeliveryStatusEvent();
        event.setNotificationId(notificationId);
        event.setCampaignId(campaignId);
        event.setUserId(userId);
        event.setStatus(status);
        event.setOccurredAt(Instant.now());

        kafkaTemplate.send(TOPIC, notificationId, event);
    }
}
