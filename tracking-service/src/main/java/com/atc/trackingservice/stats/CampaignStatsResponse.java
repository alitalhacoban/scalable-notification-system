package com.atc.trackingservice.stats;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

@Value
@JsonInclude(JsonInclude.Include.NON_NULL)
public class CampaignStatsResponse {

    @JsonProperty("campaignId")
    String campaignId;

    @JsonProperty("sentCount")
    long sentCount;

    @JsonProperty("deliveredCount")
    long deliveredCount;

    @JsonProperty("failedCount")
    long failedCount;
}
