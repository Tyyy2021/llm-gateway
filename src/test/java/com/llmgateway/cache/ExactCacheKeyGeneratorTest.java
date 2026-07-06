package com.llmgateway.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ExactCacheKeyGeneratorTest {

    private final ExactCacheKeyGenerator generator = new ExactCacheKeyGenerator(new ObjectMapper());

    @Test
    void ignoresStreamTransportFields() {
        ChatRequest first = request();
        first.setStream(Boolean.FALSE);
        first.setStreamOptions(java.util.Map.of("include_usage", true));

        ChatRequest second = request();

        assertThat(generator.keyOf(first)).isEqualTo(generator.keyOf(second));
    }

    @Test
    void changesWhenPromptChanges() {
        ChatRequest first = request();
        ChatRequest second = request();
        second.getMessages().getFirst().setContent("不同问题");

        assertThat(generator.keyOf(first)).isNotEqualTo(generator.keyOf(second));
    }

    @Test
    void ignoresNonSemanticExtraFields() {
        ChatRequest first = request();
        first.putExtra("user", "user-a");
        first.putExtra("request_id", "req-1");
        first.putExtra("client_timestamp", "2026-07-02T12:00:00Z");

        ChatRequest second = request();
        second.putExtra("user", "user-b");
        second.putExtra("request_id", "req-2");
        second.putExtra("client_timestamp", "2026-07-02T12:00:01Z");

        assertThat(generator.keyOf(first)).isEqualTo(generator.keyOf(second));
    }

    @Test
    void changesWhenTemperatureChanges() {
        ChatRequest first = request();
        ChatRequest second = request();
        second.setTemperature(0.1);

        assertThat(generator.keyOf(first)).isNotEqualTo(generator.keyOf(second));
    }

    @Test
    void changesWhenWhitelistedExtraFieldChanges() {
        ChatRequest first = request();
        first.putExtra("seed", 1);

        ChatRequest second = request();
        second.putExtra("seed", 2);

        assertThat(generator.keyOf(first)).isNotEqualTo(generator.keyOf(second));
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("你好");

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setTemperature(0.2);
        request.setMessages(new java.util.ArrayList<>(java.util.List.of(message)));
        return request;
    }
}
