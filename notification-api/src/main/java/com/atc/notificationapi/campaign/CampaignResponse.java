package com.atc.notificationapi.campaign;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.time.Instant;

@Value
@JsonInclude(JsonInclude.Include.NON_NULL)
public class CampaignResponse {

    @JsonProperty("campaignId")
    String campaignId;

    @JsonProperty("notificationCount")
    int notificationCount;

    @JsonProperty("publishedCount")
    int publishedCount;

    @JsonProperty("failedCount")
    int failedCount;

    @JsonProperty("acceptedAt")
    Instant acceptedAt;
}
