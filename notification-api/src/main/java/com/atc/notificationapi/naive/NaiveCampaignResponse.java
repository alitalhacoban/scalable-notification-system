package com.atc.notificationapi.naive;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class NaiveCampaignResponse {

	@JsonProperty("sentCount")
	private final int sentCount;

	@JsonProperty("elapsedMillis")
	private final long elapsedMillis;

	public NaiveCampaignResponse(int sentCount, long elapsedMillis) {
		this.sentCount = sentCount;
		this.elapsedMillis = elapsedMillis;
	}

	public int getSentCount() {
		return sentCount;
	}

	public long getElapsedMillis() {
		return elapsedMillis;
	}
}
