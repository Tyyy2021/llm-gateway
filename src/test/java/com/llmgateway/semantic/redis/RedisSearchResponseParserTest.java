package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisSearchResponseParserTest {

    @Test
    void parsesSearchTotalKeysAndBinaryFields() {
        List<Object> response = List.of(
                1L,
                bytes("entry-key"),
                List.of(
                        bytes("response"), bytes("{\"answer\":\"cached\"}"),
                        bytes("vector_distance"), bytes("0.125")));

        RedisSearchResult result = new RedisSearchResponseParser().parseSearch(response);

        assertThat(result.total()).isEqualTo(1);
        assertThat(result.hits()).hasSize(1);
        assertThat(result.hits().getFirst().key()).containsExactly(bytes("entry-key"));
        assertThat(result.hits().getFirst().fields().get("vector_distance"))
                .containsExactly(bytes("0.125"));
    }

    @Test
    void rejectsOddOrMalformedSearchReplies() {
        RedisSearchResponseParser parser = new RedisSearchResponseParser();

        assertThatThrownBy(() -> parser.parseSearch(List.of(1L, bytes("key"))))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    @Test
    void skipsExpiredDocumentTombstonesWithNullFields() {
        List<Object> response = Arrays.asList(1L, bytes("expired-key"), null);

        RedisSearchResult result = new RedisSearchResponseParser().parseSearch(response);

        assertThat(result.total()).isEqualTo(1);
        assertThat(result.hits()).isEmpty();
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
