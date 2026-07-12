package com.llmgateway.semantic.redis;

import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.output.NestedMultiOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.CommandArgs;
import java.util.List;
import java.util.Locale;
import reactor.core.publisher.Mono;

public final class RedisSearchReactiveCommands {
    private static final ByteArrayCodec CODEC = ByteArrayCodec.INSTANCE;

    private final LettuceRedisSearchConnection connection;

    public RedisSearchReactiveCommands(LettuceRedisSearchConnection connection) {
        this.connection = connection;
    }

    public Mono<String> executeStatus(
            RedisSearchCommand command,
            List<byte[]> arguments) {
        return connection.commands()
                .flatMapMany(commands -> commands.<String>dispatch(
                        command,
                        new StatusOutput<>(CODEC),
                        args(arguments)))
                .single()
                .onErrorMap(error -> map(command, error));
    }

    public Mono<List<Object>> executeMulti(
            RedisSearchCommand command,
            List<byte[]> arguments) {
        return connection.commands()
                .flatMapMany(commands -> commands.<List<Object>>dispatch(
                        command,
                        new NestedMultiOutput<>(CODEC),
                        args(arguments)))
                .single()
                .onErrorMap(error -> map(command, error));
    }

    private CommandArgs<byte[], byte[]> args(List<byte[]> values) {
        CommandArgs<byte[], byte[]> args = new CommandArgs<>(CODEC);
        values.forEach(args::add);
        return args;
    }

    private Throwable map(RedisSearchCommand command, Throwable error) {
        if (error instanceof RedisSearchException) {
            return error;
        }
        String message = error.getMessage() == null
                ? ""
                : error.getMessage().toLowerCase(Locale.ROOT);
        RedisSearchFailure failure;
        if (message.contains("unknown index name") || message.contains("no such index")) {
            failure = RedisSearchFailure.INDEX_NOT_FOUND;
        } else if (message.contains("index already exists")) {
            failure = RedisSearchFailure.INDEX_ALREADY_EXISTS;
        } else {
            failure = RedisSearchFailure.COMMAND;
        }
        return new RedisSearchException(command, failure, error);
    }
}
