package com.atc.trackingservice.stats;

import com.atc.common.event.DeliveryStatusEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class CampaignStatsServiceConcurrencyTest {

    private static final String CAMPAIGN_ID = "concurrency-test-campaign";
    private static final int CONCURRENT_EVENTS = 100;

    @Autowired
    private CampaignStatsService campaignStatsService;

    @Autowired
    private CampaignDeliveryStatsRepository repository;

    @BeforeEach
    @AfterEach
    void cleanUp() {
        repository.deleteById(CAMPAIGN_ID);
    }

    @Test
    void concurrentSentEventsForSameCampaignAreNotLost() throws InterruptedException {
        ExecutorService executor = Executors.newFixedThreadPool(CONCURRENT_EVENTS);
        CountDownLatch ready = new CountDownLatch(CONCURRENT_EVENTS);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(CONCURRENT_EVENTS);

        for (int i = 0; i < CONCURRENT_EVENTS; i++) {
            executor.submit(() -> {
                DeliveryStatusEvent event = new DeliveryStatusEvent();
                event.setNotificationId(java.util.UUID.randomUUID().toString());
                event.setCampaignId(CAMPAIGN_ID);
                event.setUserId("user-1");
                event.setStatus("SENT");
                event.setOccurredAt(Instant.now());

                ready.countDown();
                try {
                    start.await();
                    campaignStatsService.recordEvent(event);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        ready.await();
        start.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
        executor.shutdown();

        CampaignDeliveryStats stats = repository.findById(CAMPAIGN_ID).orElseThrow();
        assertThat(stats.getSentCount()).isEqualTo(CONCURRENT_EVENTS);
    }
}
