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
