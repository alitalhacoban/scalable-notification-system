package com.atc.notificationapi.naive;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class StubProviderClient {

	private final long latencyMillis;

	public StubProviderClient(@Value("${naive.provider.latency-ms:50}") long latencyMillis) {
		this.latencyMillis = latencyMillis;
	}

	public void send(String userId) {
		try {
			Thread.sleep(latencyMillis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new RuntimeException(e);
		}
	}
}
