package com.llmgateway.semantic.redis;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.reactive.RedisReactiveCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.protocol.ProtocolVersion;
import org.springframework.beans.factory.DisposableBean;
import reactor.core.publisher.Mono;

public final class LettuceRedisSearchConnection implements DisposableBean {
    private final RedisClient client;
    private final RedisURI redisUri;
    private volatile StatefulRedisConnection<byte[], byte[]> activeConnection;
    private Mono<StatefulRedisConnection<byte[], byte[]>> connectAttempt;

    public LettuceRedisSearchConnection(RedisURI redisUri) {
        this.redisUri = redisUri;
        this.client = RedisClient.create(redisUri);
        this.client.setOptions(ClientOptions.builder()
                .autoReconnect(true)
                .protocolVersion(ProtocolVersion.RESP2)
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .build());
    }

    public Mono<RedisReactiveCommands<byte[], byte[]>> commands() {
        return Mono.defer(() -> {
            StatefulRedisConnection<byte[], byte[]> current = activeConnection;
            if (current != null && current.isOpen()) {
                return Mono.just(current.reactive());
            }
            return connect().map(StatefulRedisConnection::reactive);
        });
    }

    private synchronized Mono<StatefulRedisConnection<byte[], byte[]>> connect() {
        if (activeConnection != null && activeConnection.isOpen()) {
            return Mono.just(activeConnection);
        }
        if (connectAttempt == null) {
            connectAttempt = Mono
                    .fromCompletionStage(client.connectAsync(ByteArrayCodec.INSTANCE, redisUri))
                    .doOnNext(connection -> activeConnection = connection)
                    .doFinally(signal -> clearConnectAttempt())
                    .cache();
        }
        return connectAttempt;
    }

    private synchronized void clearConnectAttempt() {
        connectAttempt = null;
    }

    @Override
    public void destroy() {
        StatefulRedisConnection<byte[], byte[]> current = activeConnection;
        if (current != null) {
            current.close();
        }
        client.shutdown();
    }
}
