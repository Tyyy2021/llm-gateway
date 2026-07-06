package com.llmgateway.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisExactCacheTest {

    private final GatewayProperties properties = new GatewayProperties();
    private final RedisExactCache cache = new RedisExactCache(
            properties,
            null,
            new ExactCacheKeyGenerator(new ObjectMapper()),
            new ObjectMapper());

    @Test
    void cacheableForLowRandomnessSingleChoiceRequest() {
        ChatRequest request = request();
        request.setTemperature(0.2);
        request.setTopP(0.2);
        request.setN(1);

        assertThat(cache.isCacheable(request)).isTrue();
    }

    @Test
    void doesNotCacheHighTopPRequest() {
        ChatRequest request = request();
        request.setTemperature(0.2);
        request.setTopP(0.9);

        assertThat(cache.isCacheable(request)).isFalse();
    }

    @Test
    void doesNotCacheMultipleChoiceRequest() {
        ChatRequest request = request();
        request.setTemperature(0.2);
        request.setTopP(0.2);
        request.setN(2);

        assertThat(cache.isCacheable(request)).isFalse();
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("你好");

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(new ArrayList<>(List.of(message)));
        return request;
    }
}
