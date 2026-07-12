package com.llmgateway.config;

import io.lettuce.core.RedisCredentials;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisSearchClientConfigurationTest {

    @Test
    void buildsStandaloneDatabaseZeroUriWithCredentialsAndSsl() {
        RedisProperties redis = new RedisProperties();
        redis.setHost("redis.internal");
        redis.setPort(6380);
        redis.setDatabase(0);
        redis.setUsername("gateway");
        redis.setPassword("test-password");
        redis.getSsl().setEnabled(true);
        redis.setConnectTimeout(Duration.ofSeconds(2));

        RedisURI uri = RedisSearchClientConfiguration.redisUri(redis);
        RedisCredentials credentials = uri.getCredentialsProvider()
                .resolveCredentials()
                .block();

        assertThat(uri.getHost()).isEqualTo("redis.internal");
        assertThat(uri.getPort()).isEqualTo(6380);
        assertThat(uri.getDatabase()).isZero();
        assertThat(credentials).isNotNull();
        assertThat(credentials.getUsername()).isEqualTo("gateway");
        assertThat(new String(credentials.getPassword())).isEqualTo("test-password");
        assertThat(uri.isSsl()).isTrue();
        assertThat(uri.getTimeout()).isEqualTo(Duration.ofSeconds(2));
    }

    @Test
    void buildsStandaloneDatabaseZeroUrlWithCredentialsSslAndTimeout() {
        RedisProperties redis = new RedisProperties();
        redis.setUrl("rediss://gateway:test-password@redis.internal:6380/0");
        redis.setConnectTimeout(Duration.ofSeconds(3));

        RedisURI uri = RedisSearchClientConfiguration.redisUri(redis);
        RedisCredentials credentials = uri.getCredentialsProvider()
                .resolveCredentials()
                .block();

        assertThat(uri.getHost()).isEqualTo("redis.internal");
        assertThat(uri.getPort()).isEqualTo(6380);
        assertThat(uri.getDatabase()).isZero();
        assertThat(credentials).isNotNull();
        assertThat(credentials.getUsername()).isEqualTo("gateway");
        assertThat(new String(credentials.getPassword())).isEqualTo("test-password");
        assertThat(uri.isSsl()).isTrue();
        assertThat(uri.getTimeout()).isEqualTo(Duration.ofSeconds(3));
    }

    @Test
    void rejectsNonzeroDatabaseFromProperties() {
        RedisProperties configured = new RedisProperties();
        configured.setDatabase(3);

        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(configured))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis Search requires database 0");
    }

    @Test
    void rejectsNonzeroDatabaseFromUrl() {
        RedisProperties url = new RedisProperties();
        url.setUrl("redis://localhost:6379/3");

        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(url))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis Search requires database 0");
    }

    @Test
    void rejectsNonzeroDatabasePropertyWhenUrlSelectsDatabaseZero() {
        RedisProperties conflicting = new RedisProperties();
        conflicting.setUrl("redis://localhost:6379/0");
        conflicting.setDatabase(3);

        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(conflicting))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis Search requires database 0");
    }

    @Test
    void rejectsUnsupportedTopologyAndSslBundle() {
        RedisProperties cluster = new RedisProperties();
        RedisProperties.Cluster clusterProperties = new RedisProperties.Cluster();
        clusterProperties.setNodes(List.of("redis-a:6379", "redis-b:6379"));
        cluster.setCluster(clusterProperties);

        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(cluster))
                .hasMessage("Semantic Redis Search supports standalone topology only");

        RedisProperties bundledSsl = new RedisProperties();
        bundledSsl.getSsl().setBundle("redis-bundle");
        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(bundledSsl))
                .hasMessage("Semantic Redis Search does not support SSL bundles in S5");
    }

    @Test
    void rejectsNonStandaloneRedisUrl() {
        RedisProperties sentinel = new RedisProperties();
        sentinel.setUrl(RedisURI.Builder
                .sentinel("redis.internal", 26379, "semantic-master")
                .build()
                .toURI()
                .toString());

        assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(sentinel))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis Search supports standalone topology only");
    }
}
