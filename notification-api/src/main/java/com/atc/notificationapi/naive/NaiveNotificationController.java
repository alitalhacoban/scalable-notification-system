package com.atc.notificationapi.naive;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/naive/campaigns")
public class NaiveNotificationController {

	private final StubProviderClient stubProviderClient;

	public NaiveNotificationController(StubProviderClient stubProviderClient) {
		this.stubProviderClient = stubProviderClient;
	}

	@PostMapping
	public NaiveCampaignResponse sendCampaign(@RequestBody NaiveCampaignRequest request) {
		long start = System.currentTimeMillis();
		for (int i = 0; i < request.getUserCount(); i++) {
			stubProviderClient.send("user-" + i);
		}
		long elapsed = System.currentTimeMillis() - start;
		return new NaiveCampaignResponse(request.getUserCount(), elapsed);
	}
}
