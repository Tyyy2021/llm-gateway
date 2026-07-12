package com.llmgateway.semantic.redis;

import java.util.List;
import java.util.Map;

public record RedisIndexInfo(
        String keyType,
        List<String> prefixes,
        Map<String, RedisIndexAttribute> attributes,
        long numDocs) {
    public RedisIndexInfo {
        prefixes = List.copyOf(prefixes);
        attributes = Map.copyOf(attributes);
    }
}
