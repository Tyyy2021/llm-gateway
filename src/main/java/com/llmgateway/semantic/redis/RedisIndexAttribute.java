package com.llmgateway.semantic.redis;

public record RedisIndexAttribute(
        String name,
        String type,
        String tagSeparator,
        boolean caseSensitive,
        String algorithm,
        String dataType,
        Integer dimensions,
        String distanceMetric) {
}
