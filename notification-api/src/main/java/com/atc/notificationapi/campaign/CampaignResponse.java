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

    /** Number of userIds in the request. */
    @JsonProperty("notificationCount")
    int notificationCount;

    /** Events acknowledged by Kafka. */
    @JsonProperty("publishedCount")
    int publishedCount;

    /** Events that failed or were not acknowledged within the publish timeout; retry the request. */
    @JsonProperty("failedCount")
    int failedCount;

    @JsonProperty("acceptedAt")
    Instant acceptedAt;
}
