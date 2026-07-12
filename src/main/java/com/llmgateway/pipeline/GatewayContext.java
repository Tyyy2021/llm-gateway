package com.llmgateway.pipeline;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.router.RoutingDecision;
import com.llmgateway.semantic.SemanticCacheProbe;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpHeaders;

public class GatewayContext {

    private final String requestId;
    private final ChatRequest request;
    private final HttpHeaders requestHeaders;
    private final long startNanos;
    private final Instant createdAt;
    private ApiKeyInfo apiKey;
    private RoutingDecision routingDecision;
    private String upstreamProvider;
    private boolean providerCallAttempted;
    private String actualUpstreamProvider;
    private boolean providerBackedResponse;
    private String cacheStatus = "BYPASS";
    private String cacheKey;
    private String semanticCacheStatus;
    private String semanticBypassReason;
    private String semanticLookupResult;
    private String semanticStoreResult;
    private SemanticCacheProbe semanticCacheProbe;

    private GatewayContext(ChatRequest request, HttpHeaders requestHeaders) {
        this.requestId = UUID.randomUUID().toString();
        this.request = request;
        this.requestHeaders = HttpHeaders.readOnlyHttpHeaders(requestHeaders);
        this.startNanos = System.nanoTime();
        this.createdAt = Instant.now();
    }

    public static GatewayContext create(ChatRequest request, HttpHeaders requestHeaders) {
        return new GatewayContext(request, requestHeaders);
    }

    public String requestId() {
        return requestId;
    }

    public ChatRequest request() {
        return request;
    }

    public HttpHeaders requestHeaders() {
        return requestHeaders;
    }

    public long startNanos() {
        return startNanos;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Optional<ApiKeyInfo> apiKey() {
        return Optional.ofNullable(apiKey);
    }

    public void apiKey(ApiKeyInfo apiKey) {
        this.apiKey = apiKey;
    }

    public Optional<RoutingDecision> routingDecision() {
        return Optional.ofNullable(routingDecision);
    }

    public void routingDecision(RoutingDecision routingDecision) {
        this.routingDecision = routingDecision;
    }

    public Optional<String> upstreamProvider() {
        return Optional.ofNullable(upstreamProvider);
    }

    public void upstreamProvider(String upstreamProvider) {
        this.upstreamProvider = upstreamProvider;
    }

    public boolean providerCallAttempted() {
        return providerCallAttempted;
    }

    public void providerCallAttempted(boolean providerCallAttempted) {
        this.providerCallAttempted = providerCallAttempted;
    }

    public Optional<String> actualUpstreamProvider() {
        return Optional.ofNullable(actualUpstreamProvider);
    }

    public void actualUpstreamProvider(String actualUpstreamProvider) {
        this.actualUpstreamProvider = actualUpstreamProvider;
    }

    public boolean providerBackedResponse() {
        return providerBackedResponse;
    }

    public void providerBackedResponse(boolean providerBackedResponse) {
        this.providerBackedResponse = providerBackedResponse;
    }

    public String cacheStatus() {
        return cacheStatus;
    }

    public void cacheStatus(String cacheStatus) {
        this.cacheStatus = cacheStatus;
    }

    public Optional<String> cacheKey() {
        return Optional.ofNullable(cacheKey);
    }

    public void cacheKey(String cacheKey) {
        this.cacheKey = cacheKey;
    }

    public Optional<String> semanticCacheStatus() {
        return Optional.ofNullable(semanticCacheStatus);
    }

    public void semanticCacheStatus(String semanticCacheStatus) {
        this.semanticCacheStatus = semanticCacheStatus;
    }

    public Optional<String> semanticBypassReason() {
        return Optional.ofNullable(semanticBypassReason);
    }

    public void semanticBypassReason(String semanticBypassReason) {
        this.semanticBypassReason = semanticBypassReason;
    }

    public Optional<String> semanticLookupResult() {
        return Optional.ofNullable(semanticLookupResult);
    }

    public void semanticLookupResult(String semanticLookupResult) {
        this.semanticLookupResult = semanticLookupResult;
    }

    public Optional<String> semanticStoreResult() {
        return Optional.ofNullable(semanticStoreResult);
    }

    public void semanticStoreResult(String semanticStoreResult) {
        this.semanticStoreResult = semanticStoreResult;
    }

    public Optional<SemanticCacheProbe> semanticCacheProbe() {
        return Optional.ofNullable(semanticCacheProbe);
    }

    public void semanticCacheProbe(SemanticCacheProbe semanticCacheProbe) {
        this.semanticCacheProbe = Objects.requireNonNull(
                semanticCacheProbe,
                "semanticCacheProbe");
    }

    public void clearSemanticCacheProbe() {
        this.semanticCacheProbe = null;
    }
}
