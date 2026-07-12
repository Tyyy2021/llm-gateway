package com.llmgateway.semantic.redis;

import java.util.Objects;

public final class RedisTagEscaper {
    private static final String SPECIAL = ",.<>{}[]\"':;!@#$%^&*()-+=~|/\\ ";

    private RedisTagEscaper() {
    }

    public static String escape(String value) {
        Objects.requireNonNull(value, "value");
        StringBuilder escaped = new StringBuilder(value.length() * 2);
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (SPECIAL.indexOf(current) >= 0) {
                escaped.append('\\');
            }
            escaped.append(current);
        }
        return escaped.toString();
    }
}
