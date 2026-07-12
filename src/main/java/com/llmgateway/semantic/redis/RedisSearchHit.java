package com.llmgateway.semantic.redis;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public record RedisSearchHit(byte[] key, Map<String, byte[]> fields) {
    public RedisSearchHit {
        key = key.clone();
        Map<String, byte[]> copy = new LinkedHashMap<>();
        fields.forEach((name, value) -> copy.put(name, value.clone()));
        fields = Collections.unmodifiableMap(copy);
    }

    @Override
    public byte[] key() {
        return key.clone();
    }

    @Override
    public Map<String, byte[]> fields() {
        Map<String, byte[]> copy = new LinkedHashMap<>();
        fields.forEach((name, value) -> copy.put(name, value.clone()));
        return Collections.unmodifiableMap(copy);
    }
}
