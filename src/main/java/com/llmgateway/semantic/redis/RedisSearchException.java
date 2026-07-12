package com.llmgateway.semantic.redis;

public final class RedisSearchException extends RuntimeException {
    private final RedisSearchCommand command;
    private final RedisSearchFailure failure;

    public RedisSearchException(
            RedisSearchCommand command,
            RedisSearchFailure failure,
            Throwable cause) {
        super("Redis Search " + command.name() + " failed: " + failure.name(), cause);
        this.command = command;
        this.failure = failure;
    }

    public RedisSearchCommand command() {
        return command;
    }

    public RedisSearchFailure failure() {
        return failure;
    }
}
