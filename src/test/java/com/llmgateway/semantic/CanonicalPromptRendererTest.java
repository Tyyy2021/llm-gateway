package com.llmgateway.semantic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CanonicalPromptRendererTest {

    private final CanonicalPromptRenderer renderer = new CanonicalPromptRenderer(new ObjectMapper());

    @Test
    void ignoresTransportAndNoiseFields() {
        ChatRequest first = request("Explain gateway cache.");
        first.setStream(Boolean.TRUE);
        first.setStreamOptions(Map.of("include_usage", true));
        first.putExtra("user", "user-a");
        first.putExtra("request_id", "req-a");
        first.putExtra("client_timestamp", "2026-07-06T12:00:00Z");

        ChatRequest second = request("Explain gateway cache.");
        second.putExtra("user", "user-b");
        second.putExtra("request_id", "req-b");
        second.putExtra("client_timestamp", "2026-07-06T12:00:01Z");

        assertThat(renderer.render(first)).isEqualTo(renderer.render(second));
    }

    @Test
    void changesWhenPromptChanges() {
        ChatRequest first = request("Explain gateway cache.");
        ChatRequest second = request("Explain gateway rate limiting.");

        assertThat(renderer.render(first).hash()).isNotEqualTo(renderer.render(second).hash());
    }

    @Test
    void includesOutputAffectingExtraFields() {
        ChatRequest first = request("Explain gateway cache.");
        first.putExtra("seed", 1);

        ChatRequest second = request("Explain gateway cache.");
        second.putExtra("seed", 2);

        assertThat(renderer.render(first).hash()).isNotEqualTo(renderer.render(second).hash());
    }

    @Test
    void exposesStableRendererVersion() {
        RenderedPrompt rendered = renderer.render(request("Explain gateway cache."));

        assertThat(rendered.version()).isEqualTo("chat-v1");
        assertThat(rendered.text()).contains("\"model\":\"deepseek-chat\"");
        assertThat(rendered.hash()).hasSize(64);
    }

    private ChatRequest request(String content) {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent(content);

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setTemperature(0.2);
        request.setTopP(0.2);
        request.setMaxTokens(512);
        request.setMessages(new ArrayList<>(List.of(message)));
        return request;
    }
}
