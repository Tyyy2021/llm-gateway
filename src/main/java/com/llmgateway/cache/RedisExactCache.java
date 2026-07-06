package com.llmgateway.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Component
public class RedisExactCache implements ExactCache {

    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final ExactCacheKeyGenerator keyGenerator;
    private final ObjectMapper objectMapper;

    public RedisExactCache(
            GatewayProperties properties,
            ReactiveStringRedisTemplate redisTemplate,
            ExactCacheKeyGenerator keyGenerator,
            ObjectMapper objectMapper) {
        this.properties = properties;
        this.redisTemplate = redisTemplate;
        this.keyGenerator = keyGenerator;
        this.objectMapper = objectMapper;
    }

    @Override
    public boolean isCacheable(ChatRequest request) {
        GatewayProperties.Exact exact = properties.getCache().getExact();
        if (!exact.isEnabled() || request.isStream()) {
            return false;
        }
        if (request.getTools() != null || request.getToolChoice() != null) {
            return false;
        }
        if (request.getN() != null && request.getN() != 1) {
            return false;
        }
        if (request.getTopP() != null && request.getTopP() > exact.getOnlyWhenTopPBelow()) {
            return false;
        }
        if (request.getTemperature() == null) {
            return exact.isAllowMissingTemperature();
        }
        return request.getTemperature() <= exact.getOnlyWhenTemperatureBelow();
    }

    @Override
    public String keyOf(ChatRequest request) {
        String prefix = properties.getCache().getExact().getKeyPrefix();
        return "%s:%s".formatted(prefix, keyGenerator.keyOf(request));
    }

    @Override
    public Mono<CacheLookup> lookup(ChatRequest request) {
        String key = keyOf(request);
        return redisTemplate.opsForValue()
                .get(key)
                .filter(StringUtils::hasText)
                .map(json -> CacheLookup.hit(key, readJson(json)))
                .defaultIfEmpty(CacheLookup.miss(key));
    }

    @Override
    public Mono<Void> store(String key, Object response) {
        return Mono.fromCallable(() -> objectMapper.writeValueAsString(response))
                .flatMap(json -> redisTemplate.opsForValue().set(key, json, properties.getCache().getExact().getTtl()))
                .then();
    }

    private Object readJson(String json) {
        try {
            return objectMapper.readValue(json, Object.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to deserialize cached response", ex);
        }
    }
}
