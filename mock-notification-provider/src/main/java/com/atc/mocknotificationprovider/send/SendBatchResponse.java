package com.atc.mocknotificationprovider.send;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;

import java.util.List;

@Value
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SendBatchResponse {

    @JsonProperty("results")
    List<SendNotificationResponse> results;
}
