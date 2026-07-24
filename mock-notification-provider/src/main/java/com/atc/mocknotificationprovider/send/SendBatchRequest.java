package com.atc.mocknotificationprovider.send;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.util.List;

@Data
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SendBatchRequest {

    @JsonProperty("notifications")
    private List<SendNotificationRequest> notifications;
}
