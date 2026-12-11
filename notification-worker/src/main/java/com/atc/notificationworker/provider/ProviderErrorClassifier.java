package com.atc.notificationworker.provider;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;

@Component
public class ProviderErrorClassifier {

    public FailureType classify(Exception e) {
        if (e instanceof HttpClientErrorException clientError) {
            return classifyStatus(clientError.getStatusCode().value());
        }
        return FailureType.TRANSIENT;
    }

    public FailureType classify(SendNotificationResponse result) {
        Integer errorCode = result.getErrorCode();
        return errorCode == null ? FailureType.TRANSIENT : classifyStatus(errorCode);
    }

    private FailureType classifyStatus(int status) {
        boolean clientError = status >= 400 && status < 500;
        boolean retryableClientError = status == HttpStatus.TOO_MANY_REQUESTS.value()
                || status == HttpStatus.REQUEST_TIMEOUT.value();
        return clientError && !retryableClientError ? FailureType.PERMANENT : FailureType.TRANSIENT;
    }
}
