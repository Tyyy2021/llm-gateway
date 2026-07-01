package com.llmgateway.resilience;

import com.llmgateway.provider.ProviderException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientRequestException;

@Component
public class ProviderErrorClassifier {

    public boolean retryable(Throwable error) {
        if (error instanceof ProviderException providerException) {
            return providerException.statusCode() >= 500;
        }
        return error instanceof TimeoutException
                || error instanceof WebClientRequestException;
    }

    public boolean fallbackable(Throwable error) {
        if (error instanceof CallNotPermittedException) {
            return true;
        }
        if (error instanceof ProviderException providerException) {
            return providerException.statusCode() >= 500;
        }
        return error instanceof TimeoutException
                || error instanceof WebClientRequestException;
    }
}
