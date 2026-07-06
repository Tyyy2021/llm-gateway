package com.llmgateway.resilience;

import com.llmgateway.provider.ProviderException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderErrorClassifierTest {

    private final ProviderErrorClassifier classifier = new ProviderErrorClassifier();

    @Test
    void providerRateLimitIsFallbackableButNotRetryableOnSameProvider() {
        ProviderException error = new ProviderException(429, "rate limited");

        assertThat(classifier.fallbackable(error)).isTrue();
        assertThat(classifier.retryable(error)).isFalse();
    }

    @Test
    void badRequestIsNeitherRetryableNorFallbackable() {
        ProviderException error = new ProviderException(400, "bad request");

        assertThat(classifier.fallbackable(error)).isFalse();
        assertThat(classifier.retryable(error)).isFalse();
    }
}
