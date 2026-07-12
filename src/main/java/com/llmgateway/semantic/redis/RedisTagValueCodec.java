package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;

public final class RedisTagValueCodec {
    private RedisTagValueCodec() {
    }

    public static String encode(String value) {
        Objects.requireNonNull(value, "value");
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}
