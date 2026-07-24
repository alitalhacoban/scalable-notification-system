package com.atc.notificationapi.campaign;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class CampaignResponse {

    @JsonProperty("campaignId")
    private final String campaignId;

    @JsonProperty("notificationCount")
    private final int notificationCount;

    @JsonProperty("acceptedAt")
    private final Instant acceptedAt;

    public CampaignResponse(String campaignId, int notificationCount, Instant acceptedAt) {
        this.campaignId = campaignId;
        this.notificationCount = notificationCount;
        this.acceptedAt = acceptedAt;
    }

    public String getCampaignId() {
        return campaignId;
    }

    public int getNotificationCount() {
        return notificationCount;
    }

    public Instant getAcceptedAt() {
        return acceptedAt;
    }
}
