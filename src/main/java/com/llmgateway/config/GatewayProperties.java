package com.llmgateway.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "gateway")
public class GatewayProperties {

    @Valid
    @NotEmpty
    private List<Provider> providers = new ArrayList<>();

    @Valid
    private HttpClient httpClient = new HttpClient();

    @Valid
    private Auth auth = new Auth();

    @Valid
    private RateLimit rateLimit = new RateLimit();

    @Valid
    private Cache cache = new Cache();

    @Valid
    private Routing routing = new Routing();

    @Valid
    private Resilience resilience = new Resilience();

    public List<Provider> getProviders() {
        return providers;
    }

    public void setProviders(List<Provider> providers) {
        this.providers = providers;
    }

    public HttpClient getHttpClient() {
        return httpClient;
    }

    public void setHttpClient(HttpClient httpClient) {
        this.httpClient = httpClient;
    }

    public Auth getAuth() {
        return auth;
    }

    public void setAuth(Auth auth) {
        this.auth = auth;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    public void setRateLimit(RateLimit rateLimit) {
        this.rateLimit = rateLimit;
    }

    public Cache getCache() {
        return cache;
    }

    public void setCache(Cache cache) {
        this.cache = cache;
    }

    public Routing getRouting() {
        return routing;
    }

    public void setRouting(Routing routing) {
        this.routing = routing;
    }

    public Resilience getResilience() {
        return resilience;
    }

    public void setResilience(Resilience resilience) {
        this.resilience = resilience;
    }

    public Provider primaryProvider() {
        return providers.stream()
                .filter(Provider::isEnabled)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("No enabled LLM provider configured"));
    }

    public static class Provider {
        @NotBlank
        private String name;

        @NotBlank
        private String type = "openai-compatible";

        @NotBlank
        private String baseUrl;

        private String apiKey;

        private boolean enabled = true;

        private List<String> models = new ArrayList<>();

        @Valid
        private Map<String, Pricing> pricing = new LinkedHashMap<>();

        private int weight = 100;

        private String mockBehavior = "success";

        private String mockResponse = "mock-ok";

        private Duration mockDelay = Duration.ZERO;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public String getBaseUrl() {
            return baseUrl;
        }

        public void setBaseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
        }

        public String getApiKey() {
            return apiKey;
        }

        public void setApiKey(String apiKey) {
            this.apiKey = apiKey;
        }

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public List<String> getModels() {
            return models;
        }

        public void setModels(List<String> models) {
            this.models = models;
        }

        public Map<String, Pricing> getPricing() {
            return pricing;
        }

        public void setPricing(Map<String, Pricing> pricing) {
            this.pricing = pricing;
        }

        public int getWeight() {
            return weight;
        }

        public void setWeight(int weight) {
            this.weight = weight;
        }

        public String getMockBehavior() {
            return mockBehavior;
        }

        public void setMockBehavior(String mockBehavior) {
            this.mockBehavior = mockBehavior;
        }

        public String getMockResponse() {
            return mockResponse;
        }

        public void setMockResponse(String mockResponse) {
            this.mockResponse = mockResponse;
        }

        public Duration getMockDelay() {
            return mockDelay;
        }

        public void setMockDelay(Duration mockDelay) {
            this.mockDelay = mockDelay;
        }
    }

    public static class Pricing {
        private Double inputPer1k;

        private Double outputPer1k;

        public Double getInputPer1k() {
            return inputPer1k;
        }

        public void setInputPer1k(Double inputPer1k) {
            this.inputPer1k = inputPer1k;
        }

        public Double getOutputPer1k() {
            return outputPer1k;
        }

        public void setOutputPer1k(Double outputPer1k) {
            this.outputPer1k = outputPer1k;
        }

        public boolean complete() {
            return inputPer1k != null && outputPer1k != null;
        }
    }

    public static class HttpClient {
        private Duration responseTimeout = Duration.ofSeconds(60);

        public Duration getResponseTimeout() {
            return responseTimeout;
        }

        public void setResponseTimeout(Duration responseTimeout) {
            this.responseTimeout = responseTimeout;
        }
    }

    public static class Auth {
        private boolean enabled = true;

        @Valid
        private List<ApiKey> apiKeys = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public List<ApiKey> getApiKeys() {
            return apiKeys;
        }

        public void setApiKeys(List<ApiKey> apiKeys) {
            this.apiKeys = apiKeys;
        }
    }

    public static class ApiKey {
        @NotBlank
        private String id;

        @NotBlank
        private String keyHash;

        @NotBlank
        private String tenant = "default";

        private boolean enabled = true;

        private int rateQps = 20;

        private int burst = 40;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getKeyHash() {
            return keyHash;
        }

        public void setKeyHash(String keyHash) {
            this.keyHash = keyHash;
        }

        public String getTenant() {
            return tenant;
        }

        public void setTenant(String tenant) {
            this.tenant = tenant;
        }

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getRateQps() {
            return rateQps;
        }

        public void setRateQps(int rateQps) {
            this.rateQps = rateQps;
        }

        public int getBurst() {
            return burst;
        }

        public void setBurst(int burst) {
            this.burst = burst;
        }
    }

    public static class RateLimit {
        private boolean enabled = true;

        private boolean failOpen = false;

        private String keyPrefix = "bucket";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isFailOpen() {
            return failOpen;
        }

        public void setFailOpen(boolean failOpen) {
            this.failOpen = failOpen;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }
    }

    public static class Cache {
        @Valid
        private Exact exact = new Exact();

        @Valid
        private Semantic semantic = new Semantic();

        public Exact getExact() {
            return exact;
        }

        public void setExact(Exact exact) {
            this.exact = exact;
        }

        public Semantic getSemantic() {
            return semantic;
        }

        public void setSemantic(Semantic semantic) {
            this.semantic = semantic;
        }
    }

    public static class Exact {
        private boolean enabled = true;

        private Duration ttl = Duration.ofMinutes(30);

        private double onlyWhenTemperatureBelow = 0.3;

        private double onlyWhenTopPBelow = 0.3;

        private boolean allowMissingTemperature = false;

        private String keyPrefix = "cache:exact";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getTtl() {
            return ttl;
        }

        public void setTtl(Duration ttl) {
            this.ttl = ttl;
        }

        public double getOnlyWhenTemperatureBelow() {
            return onlyWhenTemperatureBelow;
        }

        public void setOnlyWhenTemperatureBelow(double onlyWhenTemperatureBelow) {
            this.onlyWhenTemperatureBelow = onlyWhenTemperatureBelow;
        }

        public double getOnlyWhenTopPBelow() {
            return onlyWhenTopPBelow;
        }

        public void setOnlyWhenTopPBelow(double onlyWhenTopPBelow) {
            this.onlyWhenTopPBelow = onlyWhenTopPBelow;
        }

        public boolean isAllowMissingTemperature() {
            return allowMissingTemperature;
        }

        public void setAllowMissingTemperature(boolean allowMissingTemperature) {
            this.allowMissingTemperature = allowMissingTemperature;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }
    }

    public static class Semantic {
        private boolean enabled = false;

        private Duration ttl = Duration.ofMinutes(30);

        private double threshold = 0.95;

        private int topK = 3;

        private int maxEntriesPerNamespace = 10_000;

        private String namespaceScope = "tenant";

        private double onlyWhenTemperatureBelow = 0.3;

        private double onlyWhenTopPBelow = 0.3;

        private boolean allowMissingTemperature = false;

        @Valid
        private SemanticEmbedding embedding = new SemanticEmbedding();

        @Valid
        private SemanticVectorStore vectorStore = new SemanticVectorStore();

        @Valid
        private SemanticResilience resilience = new SemanticResilience();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getTtl() {
            return ttl;
        }

        public void setTtl(Duration ttl) {
            this.ttl = ttl;
        }

        public double getThreshold() {
            return threshold;
        }

        public void setThreshold(double threshold) {
            this.threshold = threshold;
        }

        public int getTopK() {
            return topK;
        }

        public void setTopK(int topK) {
            this.topK = topK;
        }

        public int getMaxEntriesPerNamespace() {
            return maxEntriesPerNamespace;
        }

        public void setMaxEntriesPerNamespace(int maxEntriesPerNamespace) {
            this.maxEntriesPerNamespace = maxEntriesPerNamespace;
        }

        public String getNamespaceScope() {
            return namespaceScope;
        }

        public void setNamespaceScope(String namespaceScope) {
            this.namespaceScope = namespaceScope;
        }

        public double getOnlyWhenTemperatureBelow() {
            return onlyWhenTemperatureBelow;
        }

        public void setOnlyWhenTemperatureBelow(double onlyWhenTemperatureBelow) {
            this.onlyWhenTemperatureBelow = onlyWhenTemperatureBelow;
        }

        public double getOnlyWhenTopPBelow() {
            return onlyWhenTopPBelow;
        }

        public void setOnlyWhenTopPBelow(double onlyWhenTopPBelow) {
            this.onlyWhenTopPBelow = onlyWhenTopPBelow;
        }

        public boolean isAllowMissingTemperature() {
            return allowMissingTemperature;
        }

        public void setAllowMissingTemperature(boolean allowMissingTemperature) {
            this.allowMissingTemperature = allowMissingTemperature;
        }

        public SemanticEmbedding getEmbedding() {
            return embedding;
        }

        public void setEmbedding(SemanticEmbedding embedding) {
            this.embedding = embedding;
        }

        public SemanticVectorStore getVectorStore() {
            return vectorStore;
        }

        public void setVectorStore(SemanticVectorStore vectorStore) {
            this.vectorStore = vectorStore;
        }

        public SemanticResilience getResilience() {
            return resilience;
        }

        public void setResilience(SemanticResilience resilience) {
            this.resilience = resilience;
        }
    }

    public static class SemanticEmbedding {
        private String type = "local-lexical";

        private String provider = "local-lexical";

        private String baseUrl;

        private String apiKey;

        private String model = "local-lexical-v1";

        private int dimensions = 256;

        private String spaceId = "local-lexical-v1-256-v1";

        private Duration timeout = Duration.ofSeconds(1);

        private Double inputPer1k;

        private String currency;

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public String getProvider() {
            return provider;
        }

        public void setProvider(String provider) {
            this.provider = provider;
        }

        public String getBaseUrl() {
            return baseUrl;
        }

        public void setBaseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
        }

        public String getApiKey() {
            return apiKey;
        }

        public void setApiKey(String apiKey) {
            this.apiKey = apiKey;
        }

        public String getModel() {
            return model;
        }

        public void setModel(String model) {
            this.model = model;
        }

        public int getDimensions() {
            return dimensions;
        }

        public void setDimensions(int dimensions) {
            this.dimensions = dimensions;
        }

        public String getSpaceId() {
            return spaceId;
        }

        public void setSpaceId(String spaceId) {
            this.spaceId = spaceId;
        }

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public Double getInputPer1k() {
            return inputPer1k;
        }

        public void setInputPer1k(Double inputPer1k) {
            this.inputPer1k = inputPer1k;
        }

        public String getCurrency() {
            return currency;
        }

        public void setCurrency(String currency) {
            this.currency = currency;
        }
    }

    public static class SemanticResilience {
        @Valid
        private SemanticCircuitBreaker embedding = new SemanticCircuitBreaker();

        @Valid
        private SemanticCircuitBreaker vectorStore = new SemanticCircuitBreaker();

        public SemanticCircuitBreaker getEmbedding() {
            return embedding;
        }

        public void setEmbedding(SemanticCircuitBreaker embedding) {
            this.embedding = embedding;
        }

        public SemanticCircuitBreaker getVectorStore() {
            return vectorStore;
        }

        public void setVectorStore(SemanticCircuitBreaker vectorStore) {
            this.vectorStore = vectorStore;
        }
    }

    public static class SemanticCircuitBreaker {
        private float failureRateThreshold = 50;

        private int slidingWindowSize = 20;

        private int minimumNumberOfCalls = 10;

        private Duration waitDurationOpen = Duration.ofSeconds(30);

        private int permittedCallsHalfOpen = 3;

        public float getFailureRateThreshold() {
            return failureRateThreshold;
        }

        public void setFailureRateThreshold(float failureRateThreshold) {
            this.failureRateThreshold = failureRateThreshold;
        }

        public int getSlidingWindowSize() {
            return slidingWindowSize;
        }

        public void setSlidingWindowSize(int slidingWindowSize) {
            this.slidingWindowSize = slidingWindowSize;
        }

        public int getMinimumNumberOfCalls() {
            return minimumNumberOfCalls;
        }

        public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
            this.minimumNumberOfCalls = minimumNumberOfCalls;
        }

        public Duration getWaitDurationOpen() {
            return waitDurationOpen;
        }

        public void setWaitDurationOpen(Duration waitDurationOpen) {
            this.waitDurationOpen = waitDurationOpen;
        }

        public int getPermittedCallsHalfOpen() {
            return permittedCallsHalfOpen;
        }

        public void setPermittedCallsHalfOpen(int permittedCallsHalfOpen) {
            this.permittedCallsHalfOpen = permittedCallsHalfOpen;
        }
    }

    public static class SemanticVectorStore {
        private String type = "in-memory";

        private String keyPrefix = "llmgw:semantic";

        private boolean initializeSchema = true;

        private Duration timeout = Duration.ofMillis(200);

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }

        public boolean isInitializeSchema() {
            return initializeSchema;
        }

        public void setInitializeSchema(boolean initializeSchema) {
            this.initializeSchema = initializeSchema;
        }

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }
    }

    public static class Routing {
        private String strategy = "model-alias";

        private int defaultOutputTokens = 1024;

        public String getStrategy() {
            return strategy;
        }

        public void setStrategy(String strategy) {
            this.strategy = strategy;
        }

        public int getDefaultOutputTokens() {
            return defaultOutputTokens;
        }

        public void setDefaultOutputTokens(int defaultOutputTokens) {
            this.defaultOutputTokens = defaultOutputTokens;
        }
    }

    public static class Resilience {
        private Duration timeout = Duration.ofSeconds(15);

        @Valid
        private Retry retry = new Retry();

        @Valid
        private CircuitBreaker circuitBreaker = new CircuitBreaker();

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public Retry getRetry() {
            return retry;
        }

        public void setRetry(Retry retry) {
            this.retry = retry;
        }

        public CircuitBreaker getCircuitBreaker() {
            return circuitBreaker;
        }

        public void setCircuitBreaker(CircuitBreaker circuitBreaker) {
            this.circuitBreaker = circuitBreaker;
        }
    }

    public static class Retry {
        private int maxAttempts = 3;

        private Duration backoff = Duration.ofMillis(200);

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getBackoff() {
            return backoff;
        }

        public void setBackoff(Duration backoff) {
            this.backoff = backoff;
        }
    }

    public static class CircuitBreaker {
        private float failureRateThreshold = 50;

        private int slidingWindowSize = 20;

        private int minimumNumberOfCalls = 5;

        private Duration waitDurationOpen = Duration.ofSeconds(10);

        private int permittedCallsHalfOpen = 3;

        public float getFailureRateThreshold() {
            return failureRateThreshold;
        }

        public void setFailureRateThreshold(float failureRateThreshold) {
            this.failureRateThreshold = failureRateThreshold;
        }

        public int getSlidingWindowSize() {
            return slidingWindowSize;
        }

        public void setSlidingWindowSize(int slidingWindowSize) {
            this.slidingWindowSize = slidingWindowSize;
        }

        public int getMinimumNumberOfCalls() {
            return minimumNumberOfCalls;
        }

        public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
            this.minimumNumberOfCalls = minimumNumberOfCalls;
        }

        public Duration getWaitDurationOpen() {
            return waitDurationOpen;
        }

        public void setWaitDurationOpen(Duration waitDurationOpen) {
            this.waitDurationOpen = waitDurationOpen;
        }

        public int getPermittedCallsHalfOpen() {
            return permittedCallsHalfOpen;
        }

        public void setPermittedCallsHalfOpen(int permittedCallsHalfOpen) {
            this.permittedCallsHalfOpen = permittedCallsHalfOpen;
        }
    }
}
