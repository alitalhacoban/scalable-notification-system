package com.atc.common.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.time.Instant;

@Data
@JsonInclude(JsonInclude.Include.NON_NULL)
public class NotificationRequestedEvent {

    @JsonProperty("notificationId")
    private String notificationId;

    @JsonProperty("campaignId")
    private String campaignId;

    @JsonProperty("userId")
    private String userId;

    @JsonProperty("title")
    private String title;

    @JsonProperty("body")
    private String body;

    @JsonProperty("requestedAt")
    private Instant requestedAt;
}
