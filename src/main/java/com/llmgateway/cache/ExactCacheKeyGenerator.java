package com.llmgateway.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.llmgateway.api.dto.ChatRequest;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

@Component
public class ExactCacheKeyGenerator {

    private static final List<String> OUTPUT_AFFECTING_FIELDS = List.of(
            "model",
            "messages",
            "temperature",
            "top_p",
            "max_tokens",
            "tools",
            "tool_choice",
            "response_format",
            "seed",
            "n",
            "stop",
            "presence_penalty",
            "frequency_penalty",
            "logit_bias");

    private final ObjectMapper canonicalMapper;

    public ExactCacheKeyGenerator(ObjectMapper objectMapper) {
        this.canonicalMapper = JsonMapper.builder()
                .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
                .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .build();
    }

    public String keyOf(ChatRequest request) {
        JsonNode tree = canonicalMapper.valueToTree(request);
        ObjectNode cacheKeyView = JsonNodeFactory.instance.objectNode();
        if (tree instanceof ObjectNode objectNode) {
            for (String field : OUTPUT_AFFECTING_FIELDS) {
                JsonNode value = objectNode.get(field);
                if (value != null && !value.isNull()) {
                    cacheKeyView.set(field, value);
                }
            }
        }
        byte[] canonicalJson = writeCanonicalJson(sortRecursively(cacheKeyView));
        return sha256Hex(canonicalJson);
    }

    private JsonNode sortRecursively(JsonNode node) {
        if (node == null || node.isNull() || node.isValueNode()) {
            return node;
        }
        if (node.isArray()) {
            ArrayNode sortedArray = JsonNodeFactory.instance.arrayNode();
            node.forEach(child -> sortedArray.add(sortRecursively(child)));
            return sortedArray;
        }
        ObjectNode sortedObject = JsonNodeFactory.instance.objectNode();
        Map<String, JsonNode> fields = new TreeMap<>();
        Iterator<Map.Entry<String, JsonNode>> iterator = node.fields();
        while (iterator.hasNext()) {
            Map.Entry<String, JsonNode> field = iterator.next();
            fields.put(field.getKey(), sortRecursively(field.getValue()));
        }
        fields.forEach(sortedObject::set);
        return sortedObject;
    }

    private byte[] writeCanonicalJson(JsonNode node) {
        try {
            return canonicalMapper.writeValueAsBytes(node);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to canonicalize cache key", ex);
        }
    }

    private String sha256Hex(byte[] value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value);
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
