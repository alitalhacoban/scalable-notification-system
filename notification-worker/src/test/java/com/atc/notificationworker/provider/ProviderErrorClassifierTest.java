package com.atc.notificationworker.provider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpStatusCode;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderErrorClassifierTest {

    private final ProviderErrorClassifier classifier = new ProviderErrorClassifier();

    @ParameterizedTest
    @ValueSource(ints = {400, 401, 403, 404, 422})
    void nonRetryableClientErrorsArePermanent(int status) {
        assertThat(classifier.classify(HttpClientErrorException.create(HttpStatusCode.valueOf(status), "x", null, null, null)))
                .isEqualTo(FailureType.PERMANENT);
        assertThat(classifier.classify(failedResult(status))).isEqualTo(FailureType.PERMANENT);
    }

    @ParameterizedTest
    @ValueSource(ints = {408, 429})
    void retryableClientErrorsAreTransient(int status) {
        assertThat(classifier.classify(HttpClientErrorException.create(HttpStatusCode.valueOf(status), "x", null, null, null)))
                .isEqualTo(FailureType.TRANSIENT);
        assertThat(classifier.classify(failedResult(status))).isEqualTo(FailureType.TRANSIENT);
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 503})
    void serverErrorsAreTransient(int status) {
        assertThat(classifier.classify(HttpServerErrorException.create(HttpStatusCode.valueOf(status), "x", null, null, null)))
                .isEqualTo(FailureType.TRANSIENT);
        assertThat(classifier.classify(failedResult(status))).isEqualTo(FailureType.TRANSIENT);
    }

    @Test
    void nonHttpFailuresAreTransient() {
        assertThat(classifier.classify(new ResourceAccessException("connection refused"))).isEqualTo(FailureType.TRANSIENT);
        assertThat(classifier.classify(new ProviderRateLimitTimeoutException("timeout"))).isEqualTo(FailureType.TRANSIENT);
        assertThat(classifier.classify(new IllegalStateException("unknown"))).isEqualTo(FailureType.TRANSIENT);
    }

    @Test
    void itemResultWithoutErrorCodeIsTransient() {
        assertThat(classifier.classify(new SendNotificationResponse("n-1", "FAILED", null, null, "boom", null)))
                .isEqualTo(FailureType.TRANSIENT);
    }

    private static SendNotificationResponse failedResult(int status) {
        return new SendNotificationResponse("n-1", "FAILED", null, null, "error", status);
    }
}
