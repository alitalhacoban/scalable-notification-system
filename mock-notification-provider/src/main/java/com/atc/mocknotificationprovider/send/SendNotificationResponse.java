package com.atc.mocknotificationprovider.send;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.time.Instant;

@Value
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SendNotificationResponse {

    @JsonProperty("notificationId")
    String notificationId;

    @JsonProperty("status")
    String status;

    @JsonProperty("providerMessageId")
    String providerMessageId;

    @JsonProperty("sentAt")
    Instant sentAt;

    @JsonProperty("error")
    String error;

    /** HTTP status the item failed with (e.g. 422); null for SENT results. */
    @JsonProperty("errorCode")
    Integer errorCode;
}
