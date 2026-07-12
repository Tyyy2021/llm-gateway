package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisTagValueCodecTest {

    @Test
    void roundTripsCommaCaseAndUnicodeWithoutSeparator() {
        String value = "Provider,Model-中文-v1";

        String encoded = RedisTagValueCodec.encode(value);

        assertThat(encoded).doesNotContain(",");
        assertThat(encoded).matches("[A-Za-z0-9_-]+");
        assertThat(new String(
                        Base64.getUrlDecoder().decode(encoded),
                        StandardCharsets.UTF_8))
                .isEqualTo(value);
    }

    @Test
    void preservesCaseDistinctValues() {
        assertThat(RedisTagValueCodec.encode("ModelA"))
                .isNotEqualTo(RedisTagValueCodec.encode("modela"));
    }

    @Test
    void omitsPaddingForShortInput() {
        assertThat(RedisTagValueCodec.encode("a"))
                .isEqualTo("YQ")
                .doesNotContain("=");
    }
}
