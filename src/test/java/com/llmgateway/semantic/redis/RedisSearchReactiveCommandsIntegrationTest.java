package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class RedisSearchReactiveCommandsIntegrationTest extends RedisStackIntegrationTestSupport {
    private LettuceRedisSearchConnection connection;
    private RedisSearchReactiveCommands commands;

    @BeforeEach
    void setUp() {
        connection = new LettuceRedisSearchConnection(redisUri());
        commands = new RedisSearchReactiveCommands(connection);
    }

    @AfterEach
    void tearDown() {
        connection.destroy();
    }

    @Test
    void createsAndInspectsAHashIndex() {
        String index = "protocol-test-" + UUID.randomUUID();
        List<byte[]> create = ascii(
                index, "ON", "HASH", "PREFIX", "1", index + ":",
                "SCHEMA", "namespace_hash", "TAG");

        StepVerifier.create(commands.executeStatus(RedisSearchCommand.FT_CREATE, create))
                .expectNext("OK")
                .verifyComplete();

        StepVerifier.create(commands.executeMulti(
                        RedisSearchCommand.FT_INFO,
                        ascii(index)))
                .assertNext(info -> assertThat(info).isNotEmpty())
                .verifyComplete();
    }

    private List<byte[]> ascii(String... values) {
        return Arrays.stream(values)
                .map(value -> value.getBytes(StandardCharsets.UTF_8))
                .toList();
    }
}
