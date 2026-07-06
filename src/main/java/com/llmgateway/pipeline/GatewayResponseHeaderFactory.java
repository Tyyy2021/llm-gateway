package com.llmgateway.pipeline;

import com.llmgateway.observability.GatewayObservationFactory;
import com.llmgateway.observability.GatewayObservationSnapshot;
import java.util.Locale;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;

@Component
public class GatewayResponseHeaderFactory {

    private final GatewayObservationFactory observationFactory;

    public GatewayResponseHeaderFactory() {
        this(new GatewayObservationFactory());
    }

    @Autowired
    public GatewayResponseHeaderFactory(GatewayObservationFactory observationFactory) {
        this.observationFactory = observationFactory;
    }

    public HttpHeaders create(GatewayContext context, boolean includeProvider) {
        HttpHeaders headers = new HttpHeaders();
        apply(context, headers, includeProvider);
        return headers;
    }

    public void apply(GatewayContext context, HttpHeaders headers, boolean includeProvider) {
        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        headers.set("x-gateway-request-id", context.requestId());
        headers.set("x-gateway-cache", context.cacheStatus());
        headers.set("x-gateway-served-by", snapshot.servedBy().name().toLowerCase(Locale.ROOT));
        context.semanticCacheStatus().ifPresent(value ->
                headers.set("x-gateway-semantic-cache", value));
        context.semanticBypassReason()
                .map(this::publicSemanticReason)
                .ifPresent(reason -> headers.set("x-gateway-semantic-bypass-reason", reason));
        if (includeProvider && context.providerBackedResponse()) {
            context.actualUpstreamProvider()
                    .or(context::upstreamProvider)
                    .ifPresent(provider -> headers.set("x-gateway-provider", provider));
        }
        context.apiKey().ifPresent(apiKey ->
                headers.set("x-gateway-key-id", apiKey.id()));
    }

    private String publicSemanticReason(String reason) {
        return switch (reason) {
            case "DISABLED", "CACHE_OFF", "STREAM", "MISSING_TEMPERATURE", "HIGH_TEMPERATURE",
                    "HIGH_TOP_P", "MULTIPLE_N", "TOOLS_PRESENT", "TOOL_CHOICE_PRESENT",
                    "UNSUPPORTED_REQUEST_SHAPE", "UNSUPPORTED_EXTRA_FIELD",
                    "UNSUPPORTED_MESSAGE_CONTENT", "LOOKUP_ERROR" -> reason;
            default -> "INTERNAL_ERROR";
        };
    }
}
