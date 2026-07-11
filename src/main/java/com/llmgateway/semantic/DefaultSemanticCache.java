package com.llmgateway.semantic;

import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class DefaultSemanticCache implements SemanticCache {

    private static final String CACHE_CONTROL_HEADER = "x-gateway-cache";
    private static final String CACHE_OFF = "off";
    private static final Set<String> NOISE_EXTRA_FIELDS = Set.of(
            "user",
            "request_id",
            "client_timestamp");

    private final GatewayProperties properties;
    private final CanonicalPromptRenderer renderer;
    private final EmbeddingClient embeddingClient;
    private final VectorStore vectorStore;
    private final SemanticCacheNamespace namespace;
    private final Clock clock;

    @Autowired
    public DefaultSemanticCache(
            GatewayProperties properties,
            CanonicalPromptRenderer renderer,
            EmbeddingClient embeddingClient,
            VectorStore vectorStore,
            SemanticCacheNamespace namespace) {
        this(properties, renderer, embeddingClient, vectorStore, namespace, Clock.systemUTC());
    }

    public DefaultSemanticCache(
            GatewayProperties properties,
            CanonicalPromptRenderer renderer,
            EmbeddingClient embeddingClient,
            VectorStore vectorStore,
            SemanticCacheNamespace namespace,
            Clock clock) {
        this.properties = properties;
        this.renderer = renderer;
        this.embeddingClient = embeddingClient;
        this.vectorStore = vectorStore;
        this.namespace = namespace;
        this.clock = clock;
    }

    @Override
    public boolean isCacheable(GatewayContext context) {
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        ChatRequest request = context.request();
        if (!semantic.isEnabled()) {
            return bypass(context, SemanticBypassReason.DISABLED);
        }
        if (cacheOff(context.requestHeaders())) {
            return bypass(context, SemanticBypassReason.CACHE_OFF);
        }
        if (request.isStream()) {
            return bypass(context, SemanticBypassReason.STREAM);
        }
        if (request.getTemperature() == null && !semantic.isAllowMissingTemperature()) {
            return bypass(context, SemanticBypassReason.MISSING_TEMPERATURE);
        }
        if (request.getTemperature() != null
                && request.getTemperature() > semantic.getOnlyWhenTemperatureBelow()) {
            return bypass(context, SemanticBypassReason.HIGH_TEMPERATURE);
        }
        if (request.getTopP() != null && request.getTopP() > semantic.getOnlyWhenTopPBelow()) {
            return bypass(context, SemanticBypassReason.HIGH_TOP_P);
        }
        if (request.getN() != null && request.getN() > 1) {
            return bypass(context, SemanticBypassReason.MULTIPLE_N);
        }
        if (request.getTools() != null) {
            return bypass(context, SemanticBypassReason.TOOLS_PRESENT);
        }
        if (request.getToolChoice() != null) {
            return bypass(context, SemanticBypassReason.TOOL_CHOICE_PRESENT);
        }
        if (request.getMaxTokens() != null || request.getStreamOptions() != null) {
            return bypass(context, SemanticBypassReason.UNSUPPORTED_REQUEST_SHAPE);
        }
        if (!supportedMessages(request)) {
            return bypass(context, SemanticBypassReason.UNSUPPORTED_MESSAGE_CONTENT);
        }
        if (!supportedExtraFields(request)) {
            return bypass(context, SemanticBypassReason.UNSUPPORTED_EXTRA_FIELD);
        }
        return true;
    }

    @Override
    public Mono<SemanticCacheLookup> lookup(GatewayContext context) {
        RenderedPrompt rendered = renderer.render(context.request());
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        String cacheNamespace = namespace.namespace(context);
        String namespaceHash = namespace.namespaceHash(context);
        return embeddingClient.embed(semantic.getEmbedding().getModel(), rendered.text())
                .flatMap(embedding -> vectorStore.search(new SemanticCacheQuery(
                                cacheNamespace,
                                namespaceHash,
                                rendered.version(),
                                embedding.model(),
                                embedding.vector(),
                                semantic.getTopK()))
                        .map(results -> results.stream()
                                .filter(result -> rendered.version().equals(
                                        result.entry().rendererVersion()))
                                .filter(result -> embedding.model().equals(
                                        result.entry().embeddingSpace()))
                                .findFirst()
                                .map(result -> result.similarity() >= semantic.getThreshold()
                                        ? SemanticCacheLookup.hit(
                                                result.entry().responseBody(), result.similarity())
                                        : SemanticCacheLookup.miss(result.similarity()))
                                .orElseGet(SemanticCacheLookup::miss)));
    }

    @Override
    public Mono<Void> store(GatewayContext context, GatewayResponse response) {
        if (!context.providerBackedResponse() || !isCacheable(context)) {
            return Mono.empty();
        }
        RenderedPrompt rendered = renderer.render(context.request());
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        Instant createdAt = clock.instant();
        return embeddingClient.embed(semantic.getEmbedding().getModel(), rendered.text())
                .flatMap(embedding -> vectorStore.upsert(new SemanticCacheEntry(
                        rendered.hash(),
                        namespace.namespace(context),
                        namespace.namespaceHash(context),
                        rendered.hash(),
                        rendered.version(),
                        embedding.model(),
                        embedding.vector(),
                        response.body(),
                        createdAt,
                        createdAt.plus(semantic.getTtl()))));
    }

    private boolean bypass(GatewayContext context, SemanticBypassReason reason) {
        context.semanticBypassReason(reason.name());
        return false;
    }

    private boolean cacheOff(HttpHeaders headers) {
        return CACHE_OFF.equalsIgnoreCase(headers.getFirst(CACHE_CONTROL_HEADER));
    }

    private boolean supportedMessages(ChatRequest request) {
        for (ChatMessage message : request.getMessages()) {
            if (!(message.getContent() instanceof String)) {
                return false;
            }
        }
        return true;
    }

    private boolean supportedExtraFields(ChatRequest request) {
        return request.getExtra().keySet().stream()
                .allMatch(NOISE_EXTRA_FIELDS::contains);
    }
}
