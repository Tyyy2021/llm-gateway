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
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

@Component
public class ExactCacheKeyGenerator {

    private final ObjectMapper canonicalMapper;

    public ExactCacheKeyGenerator(ObjectMapper objectMapper) {
        this.canonicalMapper = JsonMapper.builder()
                .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
                .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .build();
    }

    public String keyOf(ChatRequest request) {
        JsonNode tree = canonicalMapper.valueToTree(request);
        if (tree instanceof ObjectNode objectNode) {
            objectNode.remove("stream");
            objectNode.remove("stream_options");
        }
        byte[] canonicalJson = writeCanonicalJson(sortRecursively(tree));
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
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append("%02x".formatted(b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
