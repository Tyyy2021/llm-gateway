package com.llmgateway.semantic.redis;

import io.lettuce.core.RedisURI;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
abstract class RedisStackIntegrationTestSupport {
    static final DockerImageName IMAGE = DockerImageName.parse(
            "redis/redis-stack-server:7.4.0-v8");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(IMAGE)
            .withExposedPorts(6379);

    protected RedisURI redisUri() {
        return RedisURI.Builder
                .redis(REDIS.getHost(), REDIS.getMappedPort(6379))
                .withTimeout(Duration.ofSeconds(2))
                .build();
    }
}
