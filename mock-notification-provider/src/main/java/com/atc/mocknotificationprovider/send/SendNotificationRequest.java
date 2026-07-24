package com.atc.mocknotificationprovider.send;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

@Data
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SendNotificationRequest {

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
}
