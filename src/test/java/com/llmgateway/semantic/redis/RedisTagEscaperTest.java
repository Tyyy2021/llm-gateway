package com.llmgateway.semantic.redis;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisTagEscaperTest {

    @Test
    void escapesEveryRedisTagPunctuationCharacter() {
        assertThat(RedisTagEscaper.escape("qwen/text-v1 (prod)"))
                .isEqualTo("qwen\\/text\\-v1\\ \\(prod\\)");
    }
}
