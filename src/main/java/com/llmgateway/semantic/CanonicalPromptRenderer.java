package com.llmgateway.semantic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

@Component
public class CanonicalPromptRenderer {

    public static final String VERSION = "chat-v1";

    private static final List<String> OUTPUT_AFFECTING_EXTRA_FIELDS = List.of(
            "response_format",
            "seed",
            "stop",
            "presence_penalty",
            "frequency_penalty",
            "logit_bias");

    private final ObjectMapper canonicalMapper;

    public CanonicalPromptRenderer(ObjectMapper objectMapper) {
        this.canonicalMapper = objectMapper.copy()
                .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    }

    public RenderedPrompt render(ChatRequest request) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("version", VERSION);
        view.put("model", request.getModel());
        view.put("messages", messages(request.getMessages()));
        putIfPresent(view, "max_tokens", request.getMaxTokens());
        putIfPresent(view, "temperature", request.getTemperature());
        putIfPresent(view, "top_p", request.getTopP());
        putIfPresent(view, "n", request.getN());
        putIfPresent(view, "tools", request.getTools());
        putIfPresent(view, "tool_choice", request.getToolChoice());
        for (String field : OUTPUT_AFFECTING_EXTRA_FIELDS) {
            if (request.getExtra().containsKey(field)) {
                view.put(field, request.getExtra().get(field));
            }
        }
        String text = toCanonicalJson(view);
        return new RenderedPrompt(VERSION, text, sha256(text));
    }

    private List<Map<String, Object>> messages(List<ChatMessage> messages) {
        return messages.stream()
                .map(message -> {
                    Map<String, Object> view = new LinkedHashMap<>();
                    view.put("role", message.getRole());
                    view.put("content", message.getContent());
                    return view;
                })
                .toList();
    }

    private void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private String toCanonicalJson(Map<String, Object> view) {
        try {
            return canonicalMapper.writeValueAsString(sortRecursively(view));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to render canonical prompt", ex);
        }
    }

    private Object sortRecursively(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> sorted = new TreeMap<>();
            map.forEach((key, nested) -> sorted.put(String.valueOf(key), sortRecursively(nested)));
            return sorted;
        }
        if (value instanceof List<?> list) {
            return list.stream().map(this::sortRecursively).toList();
        }
        return value;
    }

    private String sha256(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
